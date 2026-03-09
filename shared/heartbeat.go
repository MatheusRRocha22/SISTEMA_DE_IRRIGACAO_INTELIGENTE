package shared

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// ============================================================================
// HEARTBEAT E DETECÇÃO DE FALHAS - Tolerância a Falhas
// ============================================================================
// Mecanismo: sensores enviam "estou vivo" a cada N segundos.
// O servidor mantém o timestamp do último heartbeat por sensor.
// Se ultrapassar o timeout → sensor suspeito → confirmado offline após 3 falhas.
//
// Estados de um sensor:
//   online  → recebeu heartbeat recentemente
//   suspect → não recebeu no timeout, mas ainda < 3 falhas
//   offline → 3+ timeouts consecutivos sem heartbeat
// ============================================================================

type SensorStatus string

const (
	StatusOnline  SensorStatus = "online"
	StatusSuspect SensorStatus = "suspect"
	StatusOffline SensorStatus = "offline"
	StatusUnknown SensorStatus = "unknown"
)

type HeartbeatRecord struct {
	ProcessID     string
	LastHeartbeat time.Time
	Status        SensorStatus
	FailCount     int
	RegisteredAt  time.Time
	TxCount       int64 // total de heartbeats recebidos
}

type HeartbeatMonitor struct {
	mu sync.RWMutex

	sendInterval    time.Duration
	timeoutDuration time.Duration
	records         map[string]*HeartbeatRecord

	// Callback: chamado quando sensor vai offline
	onFailure func(string)
	// Callback: chamado quando sensor volta online
	onRecover func(string)

	stopChan chan struct{}
}

func NewHeartbeatMonitor(sendInterval, timeoutDuration time.Duration) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		sendInterval:    sendInterval,
		timeoutDuration: timeoutDuration,
		records:         make(map[string]*HeartbeatRecord),
		stopChan:        make(chan struct{}),
	}
}

// NormalizeProcID remove prefixo "sensor:" se presente.
// Garante que Register e Update usem sempre a mesma chave.
func NormalizeProcID(id string) string {
	return strings.TrimPrefix(id, "sensor:")
}

// Register adiciona um sensor ao monitoramento
func (hm *HeartbeatMonitor) Register(processID string) {
	processID = NormalizeProcID(processID)
	hm.mu.Lock()
	defer hm.mu.Unlock()

	hm.records[processID] = &HeartbeatRecord{
		ProcessID:     processID,
		LastHeartbeat: time.Now(),
		Status:        StatusOnline,
		RegisteredAt:  time.Now(),
	}
	fmt.Printf("💓 [Heartbeat] Registrado: %s\n", processID)
}

// Update atualiza o timestamp de um sensor (recebeu heartbeat)
func (hm *HeartbeatMonitor) Update(processID string) {
	processID = NormalizeProcID(processID)
	hm.mu.Lock()
	defer hm.mu.Unlock()

	rec, exists := hm.records[processID]
	if !exists {
		// Auto-registra se não conhecido
		hm.records[processID] = &HeartbeatRecord{
			ProcessID:     processID,
			LastHeartbeat: time.Now(),
			Status:        StatusOnline,
			RegisteredAt:  time.Now(),
		}
		return
	}

	wasOffline := rec.Status == StatusOffline
	rec.LastHeartbeat = time.Now()
	rec.Status = StatusOnline
	rec.FailCount = 0
	rec.TxCount++

	if wasOffline {
		fmt.Printf("✅ [Heartbeat] %s voltou ONLINE\n", processID)
		if hm.onRecover != nil {
			go hm.onRecover(processID)
		}
	}
}

// Unregister remove sensor do monitoramento
func (hm *HeartbeatMonitor) Unregister(processID string) {
	processID = NormalizeProcID(processID)
	hm.mu.Lock()
	defer hm.mu.Unlock()
	delete(hm.records, processID)
	fmt.Printf("🗑️  [Heartbeat] Removido: %s\n", processID)
}

// CheckFailures verifica timeouts e atualiza status. Chamado periodicamente.
func (hm *HeartbeatMonitor) CheckFailures() []string {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	var failed []string
	now := time.Now()

	for id, rec := range hm.records {
		if rec.Status == StatusOffline {
			continue
		}
		elapsed := now.Sub(rec.LastHeartbeat)
		if elapsed <= hm.timeoutDuration {
			continue
		}

		rec.FailCount++
		if rec.FailCount >= 10 { // threshold de falhas igual a 10 - mais tolerante a perda de pacotes UDP
			rec.Status = StatusOffline
			failed = append(failed, id)
			fmt.Printf("❌ [Heartbeat] %s OFFLINE (último hb: %v atrás)\n",
				id, elapsed.Round(time.Second))
			if hm.onFailure != nil {
				go hm.onFailure(id)
			}
		} else {
			rec.Status = StatusSuspect
			fmt.Printf("⚠️  [Heartbeat] %s SUSPEITO (falha %d/10, %v)\n",
				id, rec.FailCount, elapsed.Round(time.Second))
		}
	}
	return failed
}

// Start inicia a goroutine de monitoramento contínuo
func (hm *HeartbeatMonitor) Start() {
	go func() {
		ticker := time.NewTicker(hm.sendInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				hm.CheckFailures()
			case <-hm.stopChan:
				return
			}
		}
	}()
	fmt.Println("💓 [Heartbeat] Monitor iniciado")
}

// Stop encerra o monitoramento
func (hm *HeartbeatMonitor) Stop() {
	close(hm.stopChan)
}

// SetCallbacks define os callbacks de falha e recuperação
func (hm *HeartbeatMonitor) SetCallbacks(onFailure, onRecover func(string)) {
	hm.onFailure = onFailure
	hm.onRecover = onRecover
}

// GetStatus retorna status de um sensor específico
func (hm *HeartbeatMonitor) GetStatus(processID string) SensorStatus {
	processID = NormalizeProcID(processID)
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	if rec, ok := hm.records[processID]; ok {
		return rec.Status
	}
	return StatusUnknown
}

// GetAllRecords retorna snapshot de todos os records (para API)
func (hm *HeartbeatMonitor) GetAllRecords() map[string]HeartbeatRecord {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	out := make(map[string]HeartbeatRecord, len(hm.records))
	for k, v := range hm.records {
		out[k] = *v
	}
	return out
}

// GetOnlineCount conta sensores online
func (hm *HeartbeatMonitor) GetOnlineCount() int {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	n := 0
	for _, rec := range hm.records {
		if rec.Status == StatusOnline {
			n++
		}
	}
	return n
}
