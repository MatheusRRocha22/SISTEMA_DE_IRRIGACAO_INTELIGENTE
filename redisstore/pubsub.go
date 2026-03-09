package redisstore

// ============================================================================
// Objetivo: complementar o canal TCP existente com Pub/Sub Redis para
// mensagens fire-and-forget (heartbeat_ack, region_summary, notificações).
//
// IMPORTANTE: O TCP permanece como canal principal para mensagens que
// exigem ACK ou ordering garantido:
//   - sector_migrate, sector_return (ACK implícito pela execução)
//   - global_irrigate (crítico — não pode perder)
//   - election, election_ok, coordinator (ordering importa)
//
// Pub/Sub Redis é usado para:
//   - Notificações de alertas (umidade crítica, sensor offline)
//   - Broadcast de mudança de coordenador
//   - region_summary de regionais (o comandante assina)
//   - heartbeat_ack (fire-and-forget)
//   - Eventos de dashboard em tempo real
//
// Canais:
//   alerts            → alertas críticos do sistema (broadcast)
//   summary:{nodeID}  → resumos de cada regional (comandante assina todos)
//   notify:commander  → notificações ao comandante
//   notify:{regionID} → notificações a um regional específico
//   events:stream     → stream de eventos para dashboard
//
// Mensagem no canal: JSON serializado de PubSubMessage.
// ============================================================================

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"irrigacao-distribuido/shared"
)

const (
	channelAlerts        = "alerts"
	channelSummaryPrefix = "summary"
	channelNotifyPrefix  = "notify"
	channelEventsStream  = "events:stream"
)

// PubSubMessage é o envelope de mensagem publicada no Redis.
type PubSubMessage struct {
	Channel   string      `json:"channel"`
	Source    string      `json:"source"`
	Type      string      `json:"type"`
	Name      string      `json:"name"`
	Payload   interface{} `json:"payload"`
	Timestamp time.Time   `json:"timestamp"`
	Lamport   int         `json:"lamport"`
}

// Publish publica uma mensagem em um canal Redis.
// Retorna false se Redis estiver offline (sem erro — caller usa TCP como fallback).
func Publish(ctx context.Context, channel string, msg PubSubMessage) bool {
	rdb := Client()
	if rdb == nil {
		return false
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return false
	}

	if err := rdb.Publish(ctx, channel, data).Err(); err != nil {
		return false
	}
	return true
}

// PublishAlert publica um alerta crítico para todos os assinantes.
func PublishAlert(ctx context.Context, source, alertType string, payload interface{}, lamport int) {
	Publish(ctx, channelAlerts, PubSubMessage{
		Channel:   channelAlerts,
		Source:    source,
		Type:      "event",
		Name:      alertType,
		Payload:   payload,
		Timestamp: time.Now(),
		Lamport:   lamport,
	})
}

// PublishSummary publica um resumo de regional no canal próprio.
// O comandante assina summary:* para receber todos.
func PublishSummary(ctx context.Context, regionID string, payload shared.RegionSummaryPayload, lamport int) {
	channel := fmt.Sprintf("%s:%s", channelSummaryPrefix, regionID)
	Publish(ctx, channel, PubSubMessage{
		Channel:   channel,
		Source:    "regional:" + regionID,
		Type:      "event",
		Name:      "region_summary",
		Payload:   payload,
		Timestamp: time.Now(),
		Lamport:   lamport,
	})
}

// PublishNotify envia notificação a um nó específico.
func PublishNotify(ctx context.Context, targetID string, name string, payload interface{}, lamport int) bool {
	channel := fmt.Sprintf("%s:%s", channelNotifyPrefix, targetID)
	return Publish(ctx, channel, PubSubMessage{
		Channel:   channel,
		Source:    "system",
		Type:      "command",
		Name:      name,
		Payload:   payload,
		Timestamp: time.Now(),
		Lamport:   lamport,
	})
}

// PublishEventStream publica evento no stream de dashboard (fanout).
func PublishEventStream(ctx context.Context, source, evType string, details map[string]interface{}) {
	Publish(ctx, channelEventsStream, PubSubMessage{
		Channel:   channelEventsStream,
		Source:    source,
		Type:      "event",
		Name:      evType,
		Payload:   details,
		Timestamp: time.Now(),
	})
}

// SubscribeAlerts assina o canal de alertas.
// onMsg é chamado em goroutine separada para cada mensagem.
func SubscribeAlerts(ctx context.Context, onMsg func(PubSubMessage)) {
	subscribeChannel(ctx, channelAlerts, onMsg)
}

// SubscribeAllSummaries assina todos os canais de resumo (padrão summary:*).
// Usado pelo comandante para receber resumos de todos os regionais.
func SubscribeAllSummaries(ctx context.Context, onMsg func(PubSubMessage)) {
	rdb := Client()
	if rdb == nil {
		return
	}

	pattern := channelSummaryPrefix + ":*"
	pubsub := rdb.PSubscribe(ctx, pattern)

	go func() {
		defer pubsub.Close()
		ch := pubsub.Channel()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var pm PubSubMessage
				if err := json.Unmarshal([]byte(msg.Payload), &pm); err == nil {
					go onMsg(pm)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	fmt.Printf("📡 [PubSub] Assinando padrão '%s'\n", pattern)
}

// SubscribeNotifications assina notificações para um nó específico.
func SubscribeNotifications(ctx context.Context, nodeID string, onMsg func(PubSubMessage)) {
	channel := fmt.Sprintf("%s:%s", channelNotifyPrefix, nodeID)
	subscribeChannel(ctx, channel, onMsg)
}

// SubscribeEventStream assina o stream de eventos (para dashboard).
func SubscribeEventStream(ctx context.Context, onMsg func(PubSubMessage)) {
	subscribeChannel(ctx, channelEventsStream, onMsg)
}

// subscribeChannel é a implementação genérica de assinatura.
func subscribeChannel(ctx context.Context, channel string, onMsg func(PubSubMessage)) {
	rdb := Client()
	if rdb == nil {
		return
	}

	pubsub := rdb.Subscribe(ctx, channel)
	go func() {
		defer pubsub.Close()
		ch := pubsub.Channel()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var pm PubSubMessage
				if err := json.Unmarshal([]byte(msg.Payload), &pm); err == nil {
					go onMsg(pm)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	fmt.Printf("📡 [PubSub] Assinando canal '%s'\n", channel)
}

// UnsubscribeAll fecha todas as assinaturas (chamado no shutdown).
func UnsubscribeAll(ctx context.Context) {
	rdb := Client()
	if rdb == nil {
		return
	}
	// go-redis fecha subscriptions automaticamente quando o ctx é cancelado
	_ = ctx
}
