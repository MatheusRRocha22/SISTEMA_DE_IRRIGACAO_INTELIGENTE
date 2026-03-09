package redisstore

// ============================================================================
// Substitui os slices em memória (events []Event, historico map[string][]Reading)
// por estruturas Redis que sobrevivem a reinicializações.
//
// Estruturas utilizadas:
//   events:{nodeID}          → List Redis (LPUSH + LTRIM)
//     - Topo = mais recente
//     - LTRIM garante no máximo EVENTS_MAX entradas
//     - LRANGE 0 N-1 substitui a fatia events[start:]
//
//   readings:{nodeID}:{setor} → List Redis (LPUSH + LTRIM)
//     - Histórico de leituras por setor
//     - Limite = HIST_MAX (50 entradas)
//     - LRANGE retorna em ordem reversa (mais recente primeiro)
//
// Circuit breaker: todas as funções fazem fallback silencioso quando
// Redis está offline — o nodeID ainda escreve eventos em memória local.
// ============================================================================

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

const (
	eventsPrefix   = "events"
	readingsPrefix = "readings"
	EventsMax      = 500
	HistMax        = 50
)

// EventRecord é o formato serializado no Redis.
type EventRecord struct {
	ID      int64                  `json:"id"`
	Time    time.Time              `json:"time"`
	Type    string                 `json:"type"`
	Details map[string]interface{} `json:"details"`
	NodeID  string                 `json:"node_id"`
}

// ReadingRecord é o formato serializado no Redis para leituras de sensor.
type ReadingRecord struct {
	Setor         string  `json:"setor"`
	Umidade       float64 `json:"umidade"`
	AguaNoSolo    float64 `json:"agua_no_solo"`
	Irrigando     bool    `json:"irrigando"`
	TempoRestante int64   `json:"tempo_restante"`
	Timestamp     string  `json:"timestamp"`
}

// PushEvent persiste um evento no Redis.
// nodeID: "commander" ou "regional:A" etc.
func PushEvent(ctx context.Context, nodeID, evType string, details map[string]interface{}) {
	rdb := Client()
	if rdb == nil {
		return
	}

	rec := EventRecord{
		ID:      time.Now().UnixNano(),
		Time:    time.Now(),
		Type:    evType,
		Details: details,
		NodeID:  nodeID,
	}

	data, err := json.Marshal(rec)
	if err != nil {
		return
	}

	key := fmt.Sprintf("%s:%s", eventsPrefix, nodeID)
	pipe := rdb.Pipeline()
	pipe.LPush(ctx, key, data)
	pipe.LTrim(ctx, key, 0, EventsMax-1)
	pipe.Expire(ctx, key, 7*24*time.Hour) // expira após 7 dias sem uso
	if _, err := pipe.Exec(ctx); err != nil {
		// Falha silenciosa — Redis offline
	}
}

// GetEvents retorna os últimos N eventos de um nó.
// Retorna slice vazio se Redis offline ou sem eventos.
func GetEvents(ctx context.Context, nodeID string, limit int) []EventRecord {
	rdb := Client()
	if rdb == nil {
		return nil
	}

	key := fmt.Sprintf("%s:%s", eventsPrefix, nodeID)
	vals, err := rdb.LRange(ctx, key, 0, int64(limit-1)).Result()
	if err != nil {
		return nil
	}

	out := make([]EventRecord, 0, len(vals))
	for _, v := range vals {
		var rec EventRecord
		if err := json.Unmarshal([]byte(v), &rec); err == nil {
			out = append(out, rec)
		}
	}
	return out
}

// GetEventsAllNodes agrega eventos de múltiplos nós, ordenados por tempo.
func GetEventsAllNodes(ctx context.Context, nodeIDs []string, limit int) []EventRecord {
	rdb := Client()
	if rdb == nil {
		return nil
	}

	var all []EventRecord
	for _, nodeID := range nodeIDs {
		key := fmt.Sprintf("%s:%s", eventsPrefix, nodeID)
		vals, err := rdb.LRange(ctx, key, 0, int64(limit-1)).Result()
		if err != nil {
			continue
		}
		for _, v := range vals {
			var rec EventRecord
			if err := json.Unmarshal([]byte(v), &rec); err == nil {
				all = append(all, rec)
			}
		}
	}

	// Ordena por tempo decrescente (mais recente primeiro)
	for i := 0; i < len(all); i++ {
		for j := i + 1; j < len(all); j++ {
			if all[j].Time.After(all[i].Time) {
				all[i], all[j] = all[j], all[i]
			}
		}
	}

	if len(all) > limit {
		all = all[:limit]
	}
	return all
}

// PushReading persiste uma leitura de sensor no Redis.
func PushReading(ctx context.Context, nodeID string, reading ReadingRecord) {
	rdb := Client()
	if rdb == nil {
		return
	}

	data, err := json.Marshal(reading)
	if err != nil {
		return
	}

	key := fmt.Sprintf("%s:%s:%s", readingsPrefix, nodeID, reading.Setor)
	pipe := rdb.Pipeline()
	pipe.LPush(ctx, key, data)
	pipe.LTrim(ctx, key, 0, HistMax-1)
	pipe.Expire(ctx, key, 24*time.Hour)
	pipe.Exec(ctx)
}

// GetReadings retorna o histórico de leituras de um setor (mais recente primeiro).
func GetReadings(ctx context.Context, nodeID, setor string, limit int) []ReadingRecord {
	rdb := Client()
	if rdb == nil {
		return nil
	}

	key := fmt.Sprintf("%s:%s:%s", readingsPrefix, nodeID, setor)
	vals, err := rdb.LRange(ctx, key, 0, int64(limit-1)).Result()
	if err != nil {
		return nil
	}

	out := make([]ReadingRecord, 0, len(vals))
	for _, v := range vals {
		var rec ReadingRecord
		if err := json.Unmarshal([]byte(v), &rec); err == nil {
			out = append(out, rec)
		}
	}
	return out
}
