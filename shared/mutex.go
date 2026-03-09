package shared

import (
	"container/heap"
	"fmt"
	"sync"
)

// ============================================================================
// EXCLUSÃO MÚTUA DISTRIBUÍDA - Algoritmo de Ricart-Agrawala
// ============================================================================
// Problema: vários sensores querem irrigar ao mesmo tempo, mas o sistema
// hídrico tem pressão limitada. Apenas um setor pode irrigar por vez.
//
// Solução: Ricart-Agrawala com coordenador central (servidor)
//
// Fluxo:
//   1. Sensor envia REQUEST ao servidor (com timestamp Lamport)
//   2. Servidor enfileira o request na RequestHeap (menor timestamp = prioridade)
//   3. Quando o recurso está livre, servidor envia GRANT ao próximo da fila
//   4. Sensor usa o recurso, depois envia RELEASE
//   5. Servidor concede ao próximo
//
// Desempate: se timestamps iguais, menor ID de processo vence (determinístico)
// ============================================================================

// MutexRequest representa um pedido de acesso ao recurso
type MutexRequest struct {
	Timestamp  int    // Timestamp Lamport do pedido
	ProcessID  string // ID do processo solicitante
	ResourceID string // Recurso disputado (ex: "irrigation_valve")
	index      int    // Posição no heap (interno)
}

// MutexRequestHeap: fila de prioridade (min-heap por timestamp de Lamport)
type MutexRequestHeap []*MutexRequest

func (h MutexRequestHeap) Len() int { return len(h) }
func (h MutexRequestHeap) Less(i, j int) bool {
	// Menor timestamp = maior prioridade
	if h[i].Timestamp == h[j].Timestamp {
		return h[i].ProcessID < h[j].ProcessID // desempate por ID (deterministico)
	}
	return h[i].Timestamp < h[j].Timestamp
}
func (h MutexRequestHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *MutexRequestHeap) Push(x interface{}) {
	item := x.(*MutexRequest)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *MutexRequestHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	item.index = -1
	*h = old[:n-1]
	return item
}

// MutexCoordinator roda no SERVIDOR e coordena o acesso ao recurso.
// Mantém a fila de pedidos e controla quem está com o recurso.
type MutexCoordinator struct {
	mu sync.Mutex

	resourceID string
	queue      MutexRequestHeap
	holder     string // processo que atualmente detém o recurso ("" = livre)

	// Callback chamado quando concede o recurso a um processo
	// Parâmetros: processID, resourceID
	onGrant func(processID, resourceID string)
}

func NewMutexCoordinator(resourceID string, onGrant func(string, string)) *MutexCoordinator {
	return &MutexCoordinator{
		resourceID: resourceID,
		queue:      make(MutexRequestHeap, 0),
		onGrant:    onGrant,
	}
}

// ReceiveRequest registra um novo pedido de acesso.
// Chamado quando o servidor recebe uma mensagem TypeRequest/mutex_request.
func (mc *MutexCoordinator) ReceiveRequest(processID string, lamportTS int) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	req := &MutexRequest{
		Timestamp:  lamportTS,
		ProcessID:  processID,
		ResourceID: mc.resourceID,
	}
	heap.Push(&mc.queue, req)

	fmt.Printf("🔒 [Mutex] REQUEST de %s (ts=%d) | fila: %d\n",
		processID, lamportTS, mc.queue.Len())

	// Se recurso livre, concede imediatamente
	if mc.holder == "" {
		mc.grantNext()
	}
}

// ReceiveRelease processa a liberação do recurso.
// Chamado quando o servidor recebe TypeEvent/mutex_release.
func (mc *MutexCoordinator) ReceiveRelease(processID string) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	if mc.holder != processID {
		fmt.Printf("⚠️  [Mutex] RELEASE de %s mas holder é %s\n", processID, mc.holder)
		return
	}

	fmt.Printf("🔓 [Mutex] RELEASE de %s | fila restante: %d\n",
		processID, mc.queue.Len())

	mc.holder = ""
	if mc.queue.Len() > 0 {
		mc.grantNext()
	}
}

// grantNext concede o recurso ao próximo da fila (já com lock).
func (mc *MutexCoordinator) grantNext() {
	if mc.queue.Len() == 0 {
		return
	}
	req := heap.Pop(&mc.queue).(*MutexRequest)
	mc.holder = req.ProcessID
	fmt.Printf("✅ [Mutex] GRANT para %s (ts=%d)\n", req.ProcessID, req.Timestamp)
	if mc.onGrant != nil {
		go mc.onGrant(req.ProcessID, mc.resourceID)
	}
}

// Holder retorna quem está com o recurso atualmente
func (mc *MutexCoordinator) Holder() string {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return mc.holder
}

// QueueLen retorna tamanho da fila de espera
func (mc *MutexCoordinator) QueueLen() int {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	return mc.queue.Len()
}

// QueueSnapshot retorna snapshot da fila para debug/dashboard
func (mc *MutexCoordinator) QueueSnapshot() []map[string]interface{} {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	snap := make([]map[string]interface{}, len(mc.queue))
	for i, r := range mc.queue {
		snap[i] = map[string]interface{}{
			"process":   r.ProcessID,
			"timestamp": r.Timestamp,
		}
	}
	return snap
}
