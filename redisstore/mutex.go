package redisstore

// ============================================================================
// Problema: MutexCoordinator (mutex.go) mantém heap em memória.
// Se o regional coordenador cair durante uma irrigação:
//   1. O lock é perdido → nenhum sensor consegue irrigar
//   2. Ou pior: múltiplos sensores obtêm o lock simultaneamente
//
// Solução: Redis como coordenador atômico de mutex.
//
// Estruturas:
//   mutex:lock:{resourceID}   → String com holder (SET NX PX <ttl>)
//     - SET NX: atômico, só um processo consegue
//     - PX <ttl>: lock expira automaticamente se holder cair (evita deadlock)
//
//   mutex:queue:{resourceID}  → Sorted Set (score = timestamp Lamport)
//     - ZADD timestamp sensorID → enfileira pedido
//     - ZPOPMIN → retira o de menor timestamp (maior prioridade)
//     - Desempate por sensorID (lexicográfico, determinístico)
//
// Fluxo:
//   1. Sensor envia REQUEST → ReceiveRequest:
//      a. ZADD mutex:queue:{res} timestamp sensorID
//      b. Se recurso livre (lock não existe): tenta SETNX → grant
//      c. Se recurso ocupado: sensor espera na fila
//   2. Sensor envia RELEASE → ReceiveRelease:
//      a. DEL mutex:lock:{res} (só se o caller é o holder)
//      b. ZPOPMIN mutex:queue → próximo da fila → grant
//   3. Ao reiniciar coordenador: lê fila e lock do Redis, continua de onde parou
//
// Compatibilidade: RedisMutexCoordinator implementa a mesma interface
// de MutexCoordinator — pode ser trocado sem mudar regional.go.
// ============================================================================

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	mutexLockPrefix  = "mutex:lock"
	mutexQueuePrefix = "mutex:queue"

	// TTL do lock: se o holder cair, o lock expira automaticamente.
	// Deve ser maior que o tempo máximo de irrigação (volume * 20s, max ~1400s para 70mm).
	// Usamos 30 minutos como margem segura.
	mutexLockTTL = 30 * time.Minute
)

// RedisMutexCoordinator é o substituto distribuído de MutexCoordinator.
// Usa Redis para garantir exclusão mútua mesmo com failover de coordenador.
type RedisMutexCoordinator struct {
	resourceID string
	onGrant    func(processID, resourceID string)
	ctx        context.Context
}

// NewRedisMutexCoordinator cria o coordenador Redis.
// onGrant: callback chamado quando o recurso é concedido (mesmo contrato do original).
func NewRedisMutexCoordinator(ctx context.Context, resourceID string, onGrant func(string, string)) *RedisMutexCoordinator {
	return &RedisMutexCoordinator{
		resourceID: resourceID,
		onGrant:    onGrant,
		ctx:        ctx,
	}
}

// ReceiveRequest registra pedido e concede se recurso livre.
// Equivalente a MutexCoordinator.ReceiveRequest().
func (mc *RedisMutexCoordinator) ReceiveRequest(processID string, lamportTS int) {
	rdb := Client()
	if rdb == nil {
		fmt.Printf("⚠️  [RedisMutex] Redis offline — fallback: grant imediato para %s\n", processID)
		if mc.onGrant != nil {
			go mc.onGrant(processID, mc.resourceID)
		}
		return
	}

	queueKey := fmt.Sprintf("%s:%s", mutexQueuePrefix, mc.resourceID)
	lockKey := fmt.Sprintf("%s:%s", mutexLockPrefix, mc.resourceID)

	// Enfileira o pedido com score = timestamp Lamport.
	// ZAddNX: não sobrescreve se já existir (idempotente para re-requests).
	rdb.ZAddNX(mc.ctx, queueKey, redis.Z{Score: float64(lamportTS), Member: processID})
	rdb.Expire(mc.ctx, queueKey, mutexLockTTL*2)

	qLen, _ := rdb.ZCard(mc.ctx, queueKey).Result()
	fmt.Printf("🔒 [RedisMutex] REQUEST de %s (ts=%d) | fila: %d\n",
		processID, lamportTS, qLen)

	// Tenta adquirir lock atomicamente (SET NX)
	acquired, err := rdb.SetNX(mc.ctx, lockKey, processID, mutexLockTTL).Result()
	if err != nil {
		fmt.Printf("⚠️  [RedisMutex] Erro ao tentar lock: %v\n", err)
		return
	}

	if acquired {
		// Conseguiu o lock — remove da fila e faz grant
		rdb.ZRem(mc.ctx, queueKey, processID)
		fmt.Printf("✅ [RedisMutex] GRANT para %s (SET NX)\n", processID)
		if mc.onGrant != nil {
			go mc.onGrant(processID, mc.resourceID)
		}
	}
	// Se não adquiriu: sensor permanece na fila e aguarda ReceiveRelease
}

// ReceiveRelease libera o lock e concede ao próximo da fila.
// Equivalente a MutexCoordinator.ReceiveRelease().
func (mc *RedisMutexCoordinator) ReceiveRelease(processID string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	lockKey := fmt.Sprintf("%s:%s", mutexLockPrefix, mc.resourceID)
	queueKey := fmt.Sprintf("%s:%s", mutexQueuePrefix, mc.resourceID)

	// Verifica se o caller realmente é o holder (evita release indevido)
	holder, err := rdb.Get(mc.ctx, lockKey).Result()
	if err != nil {
		fmt.Printf("⚠️  [RedisMutex] RELEASE de %s mas lock não existe\n", processID)
		return
	}
	if holder != processID {
		fmt.Printf("⚠️  [RedisMutex] RELEASE de %s mas holder é %s\n", processID, holder)
		return
	}

	// Libera o lock
	rdb.Del(mc.ctx, lockKey)

	qLen, _ := rdb.ZCard(mc.ctx, queueKey).Result()
	fmt.Printf("🔓 [RedisMutex] RELEASE de %s | fila restante: %d\n", processID, qLen)

	// Concede ao próximo da fila (menor score = maior prioridade)
	mc.grantNext()
}

// grantNext tira o próximo da fila e tenta adquirir o lock para ele.
func (mc *RedisMutexCoordinator) grantNext() {
	rdb := Client()
	if rdb == nil {
		return
	}

	queueKey := fmt.Sprintf("%s:%s", mutexQueuePrefix, mc.resourceID)
	lockKey := fmt.Sprintf("%s:%s", mutexLockPrefix, mc.resourceID)

	// ZPOPMIN é atômico — pega o de menor timestamp
	results, err := rdb.ZPopMin(mc.ctx, queueKey).Result()
	if err != nil || len(results) == 0 {
		return // fila vazia
	}

	nextProcess := results[0].Member.(string)
	nextScore := results[0].Score

	// Tenta SET NX para o próximo
	acquired, err := rdb.SetNX(mc.ctx, lockKey, nextProcess, mutexLockTTL).Result()
	if err != nil {
		// Recoloca na fila se falhar
		rdb.ZAddNX(mc.ctx, queueKey, redis.Z{Score: nextScore, Member: nextProcess})
		return
	}

	if acquired {
		fmt.Printf("✅ [RedisMutex] GRANT para %s (ts=%.0f)\n", nextProcess, nextScore)
		if mc.onGrant != nil {
			go mc.onGrant(nextProcess, mc.resourceID)
		}
	} else {
		// Outro processo já pegou o lock — recoloca na fila
		rdb.ZAddNX(mc.ctx, queueKey, redis.Z{Score: nextScore, Member: nextProcess})
	}
}

// Holder retorna quem está com o lock atualmente ("" se livre).
func (mc *RedisMutexCoordinator) Holder() string {
	rdb := Client()
	if rdb == nil {
		return ""
	}
	lockKey := fmt.Sprintf("%s:%s", mutexLockPrefix, mc.resourceID)
	holder, err := rdb.Get(mc.ctx, lockKey).Result()
	if err != nil {
		return ""
	}
	return holder
}

// QueueLen retorna tamanho da fila de espera.
func (mc *RedisMutexCoordinator) QueueLen() int {
	rdb := Client()
	if rdb == nil {
		return 0
	}
	queueKey := fmt.Sprintf("%s:%s", mutexQueuePrefix, mc.resourceID)
	n, _ := rdb.ZCard(mc.ctx, queueKey).Result()
	return int(n)
}

// QueueSnapshot retorna snapshot da fila ordenada por prioridade.
func (mc *RedisMutexCoordinator) QueueSnapshot() []map[string]interface{} {
	rdb := Client()
	if rdb == nil {
		return nil
	}
	queueKey := fmt.Sprintf("%s:%s", mutexQueuePrefix, mc.resourceID)
	results, err := rdb.ZRangeWithScores(mc.ctx, queueKey, 0, -1).Result()
	if err != nil {
		return nil
	}

	snap := make([]map[string]interface{}, len(results))
	for i, z := range results {
		snap[i] = map[string]interface{}{
			"process":   z.Member,
			"timestamp": strconv.FormatFloat(z.Score, 'f', 0, 64),
		}
	}
	return snap
}

// ForceRelease libera o lock de qualquer holder (usado em recovery após crash).
func ForceReleaseMutex(ctx context.Context, resourceID string) {
	rdb := Client()
	if rdb == nil {
		return
	}
	lockKey := fmt.Sprintf("%s:%s", mutexLockPrefix, resourceID)
	rdb.Del(ctx, lockKey)
	fmt.Printf("🔑 [RedisMutex] Force release do recurso %s\n", resourceID)
}
