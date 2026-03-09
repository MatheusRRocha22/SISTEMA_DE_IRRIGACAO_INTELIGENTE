package shared

import (
	"fmt"
	"sync"
)

// ============================================================================
// RELÓGIOS LÓGICOS
// ============================================================================
// Problema: em sistemas distribuídos não há relógio global. Como ordenar
// eventos que ocorrem em máquinas diferentes?
//
// Solução 1 - Relógio de Lamport:
//   Garante ordenação PARCIAL: se A → B, então L(A) < L(B).
//   O inverso não é necessariamente verdade (não detecta concorrência).
//   Regras:
//     1. Antes de enviar/evento interno: Ci++
//     2. Ao receber m com timestamp Tm: Ci = max(Ci, Tm) + 1
//
// Solução 2 - Relógio Vetorial:
//   Garante ordenação TOTAL com detecção de CAUSALIDADE real.
//   VCi[i] = eventos locais em Pi
//   VCi[j] = quantos eventos de Pj Pi conhece
//   Regras:
//     1. Evento local: VCi[i]++
//     2. Ao enviar: inclui VCi completo
//     3. Ao receber m de Pj: VCi[k] = max(VCi[k], ts(m)[k]) ∀k, depois VCi[i]++
// ============================================================================

// ============================================================================
// RELÓGIO DE LAMPORT
// ============================================================================

type LamportClock struct {
	mu    sync.Mutex
	value int
}

func NewLamportClock() *LamportClock {
	return &LamportClock{value: 0}
}

// Tick incrementa o relógio (evento local ou envio de mensagem).
// Deve ser chamado ANTES de enviar uma mensagem.
func (lc *LamportClock) Tick() int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	lc.value++
	return lc.value
}

// Update atualiza o relógio ao RECEBER uma mensagem.
// Implementa: Ci = max(Ci, Tm) + 1
func (lc *LamportClock) Update(remote int) int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if remote >= lc.value {
		lc.value = remote + 1
	} else {
		lc.value++
	}
	return lc.value
}

// Value retorna o valor atual sem modificar
func (lc *LamportClock) Value() int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	return lc.value
}

// ============================================================================
// RELÓGIO VETORIAL
// ============================================================================

type VectorClock struct {
	mu     sync.Mutex
	procID string
	vector map[string]int
}

func NewVectorClock(procID string) *VectorClock {
	return &VectorClock{
		procID: procID,
		vector: map[string]int{procID: 0},
	}
}

// Tick incrementa a entrada local (evento ou envio).
// Retorna cópia do vetor atual para ser anexada à mensagem.
func (vc *VectorClock) Tick() map[string]int {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	vc.vector[vc.procID]++
	return vc.copyLocked()
}

// Update atualiza ao receber mensagem de 'from' com vetor 'remote'.
// Implementa: VCi[k] = max(VCi[k], remote[k]) para todo k, depois VCi[i]++
func (vc *VectorClock) Update(from string, remote map[string]int) {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	for k, v := range remote {
		if vc.vector[k] < v {
			vc.vector[k] = v
		}
	}
	vc.vector[vc.procID]++
}

// Get retorna cópia do vetor atual
func (vc *VectorClock) Get() map[string]int {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return vc.copyLocked()
}

// HappenedBefore retorna true se este relógio → other (precede causalmente).
// Condição: vc[k] <= other[k] para todo k, e pelo menos um vc[k] < other[k]
//
// Uso no projeto: verificar se uma leitura de sensor causou um evento posterior
// (ex: leitura baixa de umidade causou o pedido de irrigação).
func (vc *VectorClock) HappenedBefore(other map[string]int) bool {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return happenedBeforeNoLock(vc.vector, other)
}

// Concurrent retorna true se os dois vetores são CONCORRENTES:
// nenhum aconteceu antes do outro — sem relação causal entre si.
//
// Uso no projeto: o servidor detecta quando dois sensores enviaram
// leituras independentes (sem causalidade entre elas).
//
// CORREÇÃO DE BUG: não chama HappenedBefore() para evitar deadlock de mutex.
// Usa happenedBeforeNoLock() que opera sem adquirir vc.mu.
func (vc *VectorClock) Concurrent(other map[string]int) bool {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	// A || B  ↔  ¬(A→B) ∧ ¬(B→A)
	return !happenedBeforeNoLock(vc.vector, other) &&
		!happenedBeforeNoLock(other, vc.vector)
}

// happenedBeforeNoLock: lógica de HappenedBefore sem adquirir nenhum lock.
// Deve ser chamada apenas quando o lock já está garantido externamente,
// ou quando operamos sobre cópias imutáveis dos vetores.
func happenedBeforeNoLock(a, b map[string]int) bool {
	allLTE, atLeastOneLT := true, false
	keys := mergeKeys(a, b)
	for k := range keys {
		v1, v2 := a[k], b[k]
		if v1 > v2 {
			allLTE = false
			break
		}
		if v1 < v2 {
			atLeastOneLT = true
		}
	}
	return allLTE && atLeastOneLT
}

// CompareVectors compara dois vetores de timestamps externos (não deste relógio).
// Útil para o servidor comparar os vetores de duas mensagens recebidas.
// Retorna: "before" (a→b), "after" (b→a), "concurrent" (a||b), "equal"
func CompareVectors(a, b map[string]int) string {
	aBeforeB := happenedBeforeNoLock(a, b)
	bBeforeA := happenedBeforeNoLock(b, a)
	switch {
	case aBeforeB:
		return "before"
	case bBeforeA:
		return "after"
	default:
		// Verifica igualdade
		keys := mergeKeys(a, b)
		for k := range keys {
			if a[k] != b[k] {
				return "concurrent"
			}
		}
		return "equal"
	}
}

func (vc *VectorClock) copyLocked() map[string]int {
	cpy := make(map[string]int, len(vc.vector))
	for k, v := range vc.vector {
		cpy[k] = v
	}
	return cpy
}

func (vc *VectorClock) String() string {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return fmt.Sprintf("%v", vc.vector)
}

func mergeKeys(a, b map[string]int) map[string]struct{} {
	keys := make(map[string]struct{})
	for k := range a {
		keys[k] = struct{}{}
	}
	for k := range b {
		keys[k] = struct{}{}
	}
	return keys
}
