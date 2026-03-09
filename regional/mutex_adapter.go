package main

// ============================================================================
// ADAPTADOR — Interface MutexCoordinatorIface
// ============================================================================
// Permite que regional.go use indistintamente:
//   - shared.MutexCoordinator (in-memory, comportamento original)
//   - redisstore.RedisMutexCoordinator (distribuído, Fase 5)
//
// Ambos são adaptados para MutexCoordinatorIface.
// ============================================================================

import (
	"irrigacao-distribuido/redisstore"
	"irrigacao-distribuido/shared"
)

// MutexCoordinatorIface define o contrato de qualquer coordenador de mutex.
type MutexCoordinatorIface interface {
	ReceiveRequest(processID string, lamportTS int)
	ReceiveRelease(processID string)
	Holder() string
	QueueLen() int
	QueueSnapshot() []map[string]interface{}
}

// ---- Adaptador para shared.MutexCoordinator (in-memory, fallback) ----------

type localMutexAdapter struct {
	inner *shared.MutexCoordinator
}

func (a *localMutexAdapter) ReceiveRequest(processID string, lamportTS int) {
	a.inner.ReceiveRequest(processID, lamportTS)
}
func (a *localMutexAdapter) ReceiveRelease(processID string) {
	a.inner.ReceiveRelease(processID)
}
func (a *localMutexAdapter) Holder() string {
	return a.inner.Holder()
}
func (a *localMutexAdapter) QueueLen() int {
	return a.inner.QueueLen()
}
func (a *localMutexAdapter) QueueSnapshot() []map[string]interface{} {
	return a.inner.QueueSnapshot()
}

// ---- Adaptador para redisstore.RedisMutexCoordinator (distribuído, Fase 5) -

type redisMutexAdapter struct {
	inner *redisstore.RedisMutexCoordinator
}

func (a *redisMutexAdapter) ReceiveRequest(processID string, lamportTS int) {
	a.inner.ReceiveRequest(processID, lamportTS)
}
func (a *redisMutexAdapter) ReceiveRelease(processID string) {
	a.inner.ReceiveRelease(processID)
}
func (a *redisMutexAdapter) Holder() string {
	return a.inner.Holder()
}
func (a *redisMutexAdapter) QueueLen() int {
	return a.inner.QueueLen()
}
func (a *redisMutexAdapter) QueueSnapshot() []map[string]interface{} {
	return a.inner.QueueSnapshot()
}
