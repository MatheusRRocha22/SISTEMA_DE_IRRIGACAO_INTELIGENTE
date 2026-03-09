package redisstore

// ============================================================================
// Problema: HeartbeatMonitor usa polling de goroutine a cada sendInterval.
// Com Redis, a expiração da chave É o sinal de falha — sem polling.
//
// Estruturas:
//   heartbeat:{nodeID}:{sensorID} → String "online" com TTL = timeoutDuration
//     - Sensor "vivo" enquanto a chave existir
//     - Expirou → sensor offline (detectado por EXISTS ou Keyspace Notification)
//
//   sensor_registry:{nodeID}  → Set com todos os sensores registrados no nó
//     - Usado para listar sensores mesmo que estejam offline (chave expirada)
//
// Integração com HeartbeatMonitor existente:
//   - HeartbeatMonitor.Update(id) → também chama RedisHeartbeatUpdate()
//   - HeartbeatMonitor.Register(id) → também chama RedisHeartbeatRegister()
//   - HeartbeatMonitor.CheckFailures() continua funcionando como fallback
//
// Keyspace Notifications (opcional, requer Redis config):
//   CONFIG SET notify-keyspace-events "KEg$x"
//   Canal: __keyevent@0__:expired → detecta expiração sem polling
//
// Neste arquivo implementamos a camada Redis. A integração com
// HeartbeatMonitor é feita em shared/heartbeat.go (métodos adicionados).
// ============================================================================

import (
	"context"
	"fmt"
	"time"
)

const (
	heartbeatPrefix    = "heartbeat"
	sensorRegistryPref = "sensor_registry"
)

// HeartbeatUpdate registra um heartbeat de sensor no Redis com TTL.
// Se a chave expirar antes do próximo Update(), o sensor é considerado offline.
func HeartbeatUpdate(ctx context.Context, nodeID, sensorID string, ttl time.Duration) {
	rdb := Client()
	if rdb == nil {
		return
	}

	key := fmt.Sprintf("%s:%s:%s", heartbeatPrefix, nodeID, sensorID)
	rdb.Set(ctx, key, "online", ttl)
}

// HeartbeatRegister adiciona sensor ao registry do nó.
func HeartbeatRegister(ctx context.Context, nodeID, sensorID string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	regKey := fmt.Sprintf("%s:%s", sensorRegistryPref, nodeID)
	rdb.SAdd(ctx, regKey, sensorID)
	rdb.Expire(ctx, regKey, 30*24*time.Hour)
}

// HeartbeatUnregister remove sensor do registry.
func HeartbeatUnregister(ctx context.Context, nodeID, sensorID string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	hbKey := fmt.Sprintf("%s:%s:%s", heartbeatPrefix, nodeID, sensorID)
	regKey := fmt.Sprintf("%s:%s", sensorRegistryPref, nodeID)
	rdb.Del(ctx, hbKey)
	rdb.SRem(ctx, regKey, sensorID)
}

// HeartbeatIsAlive retorna true se o sensor tem chave ativa (não expirou).
func HeartbeatIsAlive(ctx context.Context, nodeID, sensorID string) bool {
	rdb := Client()
	if rdb == nil {
		return true // fallback conservador: assume vivo se Redis offline
	}

	key := fmt.Sprintf("%s:%s:%s", heartbeatPrefix, nodeID, sensorID)
	exists, err := rdb.Exists(ctx, key).Result()
	if err != nil {
		return true // fallback conservador
	}
	return exists > 0
}

// HeartbeatGetOffline retorna sensores registrados que não têm chave ativa.
// Equivalente ao que CheckFailures() faz por polling — mas consultando Redis.
func HeartbeatGetOffline(ctx context.Context, nodeID string) []string {
	rdb := Client()
	if rdb == nil {
		return nil
	}

	regKey := fmt.Sprintf("%s:%s", sensorRegistryPref, nodeID)
	allSensors, err := rdb.SMembers(ctx, regKey).Result()
	if err != nil {
		return nil
	}

	var offline []string
	for _, sensorID := range allSensors {
		if !HeartbeatIsAlive(ctx, nodeID, sensorID) {
			offline = append(offline, sensorID)
		}
	}
	return offline
}

// HeartbeatGetAll retorna status de todos os sensores de um nó.
// Retorna map[sensorID]isAlive
func HeartbeatGetAll(ctx context.Context, nodeID string) map[string]bool {
	rdb := Client()
	if rdb == nil {
		return nil
	}

	regKey := fmt.Sprintf("%s:%s", sensorRegistryPref, nodeID)
	allSensors, err := rdb.SMembers(ctx, regKey).Result()
	if err != nil {
		return nil
	}

	result := make(map[string]bool, len(allSensors))
	for _, sensorID := range allSensors {
		result[sensorID] = HeartbeatIsAlive(ctx, nodeID, sensorID)
	}
	return result
}

// SubscribeExpiredHeartbeats inicia goroutine que escuta expiração de chaves
// de heartbeat via Keyspace Notifications do Redis.
// onExpired é chamado com (nodeID, sensorID) quando uma chave expira.
//
// Requer: CONFIG SET notify-keyspace-events "KEg$x" no Redis.
// Se não configurado, esta função retorna sem fazer nada (fallback = polling).
func SubscribeExpiredHeartbeats(ctx context.Context, onExpired func(nodeID, sensorID string)) {
	rdb := Client()
	if rdb == nil {
		return
	}

	// Testa se Keyspace Notifications estão ativas
	config, err := rdb.ConfigGet(ctx, "notify-keyspace-events").Result()
	if err != nil {
		return
	}
	notifyConfig, _ := config["notify-keyspace-events"]
	if notifyConfig == "" {
		fmt.Println("ℹ️  [HeartbeatRedis] Keyspace Notifications não configuradas — usando polling")
		return
	}

	pubsub := rdb.Subscribe(ctx, "__keyevent@0__:expired")
	go func() {
		defer pubsub.Close()
		ch := pubsub.Channel()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				// Padrão da chave: heartbeat:{nodeID}:{sensorID}
				var nodeID, sensorID string
				key := msg.Payload
				n, _ := fmt.Sscanf(key, heartbeatPrefix+":%s", &nodeID)
				if n == 0 {
					continue
				}
				// Extrai nodeID e sensorID do padrão heartbeat:nodeID:sensorID
				// Parsing manual para evitar dependência de regexp
				prefix := heartbeatPrefix + ":"
				if len(key) <= len(prefix) {
					continue
				}
				rest := key[len(prefix):]
				// Encontra segundo ':' para separar nodeID de sensorID
				for i := 0; i < len(rest); i++ {
					if rest[i] == ':' {
						nodeID = rest[:i]
						sensorID = rest[i+1:]
						break
					}
				}
				if nodeID != "" && sensorID != "" {
					go onExpired(nodeID, sensorID)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	fmt.Println("✅ [HeartbeatRedis] Keyspace Notifications ativas — detecção por expiração")
}
