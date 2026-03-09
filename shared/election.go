package shared

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// ============================================================================
// ELEIÇÃO DE LÍDER - Algoritmo do Valentão (Bully)
// ============================================================================
// Contexto: há N servidores regionais + 1 comandante.
// O COMANDANTE é o coordenador global. Se ele cair, os REGIONAIS
// detectam via heartbeat e elegem um novo comandante entre si.
//
// Algoritmo Bully:
//   1. Processo P detecta que o comandante não responde
//   2. P envia ELECTION para todos os regionais com rank maior
//   3. Se ninguém responder em timeout → P vence → anuncia COORDINATOR
//   4. Se receber OK → P desiste e aguarda COORDINATOR
//   5. Processo com rank maior responde OK → inicia própria eleição
//   6. Quando o comandante original volta → reinicia eleição e vence
//      (maior rank sempre vence — "bully" = valentão)
//
// Rank: definido no startup de cada servidor (commander sempre tem rank máximo)
// ============================================================================

type ElectionState int

const (
	StateNormal      ElectionState = iota // Operando normalmente
	StateElection                         // Eleição em andamento
	StateCoordinator                      // Este processo é o coordenador atual
)

func (s ElectionState) String() string {
	switch s {
	case StateNormal:
		return "normal"
	case StateElection:
		return "election"
	case StateCoordinator:
		return "coordinator"
	}
	return "unknown"
}

// ElectionManager gerencia eleição de líder em um servidor
type ElectionManager struct {
	mu sync.RWMutex

	processID   string
	processRank int         // Rank: maior = mais prioritário. Commander tem rank máximo.
	processes   []rankEntry // Todos os processos conhecidos

	state         ElectionState
	coordinatorID string

	electionTimeout time.Duration // tempo máximo aguardando OK de processo maior
	responseTimeout time.Duration

	// Callbacks para envio de mensagens via TCP real
	sendElection    func(target string)
	sendOK          func(target string)
	sendCoordinator func(target string)

	okReceived   chan string
	electionDone chan struct{}
}

type rankEntry struct {
	id   string
	rank int
}

// NewElectionManager cria o gerenciador.
// processID: identificador único deste servidor (ex: "regional:A", "commander")
// processRank: maior rank = maior prioridade na eleição
// O commander deve sempre ser criado com o rank mais alto.
func NewElectionManager(processID string, processRank int, peers []rankEntry) *ElectionManager {
	// Ordena peers por rank decrescente (maior primeiro)
	sorted := make([]rankEntry, len(peers))
	copy(sorted, peers)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].rank > sorted[j].rank
	})

	return &ElectionManager{
		processID:       processID,
		processRank:     processRank,
		processes:       sorted,
		state:           StateNormal,
		electionTimeout: 3 * time.Second,
		responseTimeout: 1 * time.Second,
		okReceived:      make(chan string, 20),
	}
}

// NewRankEntry cria uma entrada de processo com rank explícito
func NewRankEntry(id string, rank int) rankEntry {
	return rankEntry{id: id, rank: rank}
}

// SetNetworkCallbacks define como as mensagens são enviadas.
// Deve ser chamado antes de iniciar qualquer eleição.
func (em *ElectionManager) SetNetworkCallbacks(
	sendElection func(string),
	sendOK func(string),
	sendCoordinator func(string),
) {
	em.mu.Lock()
	defer em.mu.Unlock()
	em.sendElection = sendElection
	em.sendOK = sendOK
	em.sendCoordinator = sendCoordinator
}

// StartElection inicia eleição. Chamado quando detecta que o coordenador falhou.
func (em *ElectionManager) StartElection() {
	em.mu.Lock()
	if em.state == StateElection {
		em.mu.Unlock()
		fmt.Printf("🗳️  [%s] Eleição já em andamento\n", em.processID)
		return
	}
	em.state = StateElection
	em.electionDone = make(chan struct{})
	done := em.electionDone
	em.mu.Unlock()

	fmt.Printf("🗳️  [%s] INICIANDO ELEIÇÃO (rank=%d)\n", em.processID, em.processRank)

	higher := em.getHigherProcesses()
	if len(higher) == 0 {
		// Sou o maior vivo → venci automaticamente
		em.becomeCoordinator()
		return
	}

	// Envia ELECTION para todos com rank maior
	for _, target := range higher {
		fmt.Printf("   📤 [%s] ELECTION → %s\n", em.processID, target)
		if em.sendElection != nil {
			go em.sendElection(target)
		}
	}

	// Aguarda respostas OK dentro do timeout
	go func() {
		select {
		case from := <-em.okReceived:
			// Processo maior está vivo → desisto, aguardo COORDINATOR
			fmt.Printf("   📥 [%s] OK de %s → aguardando COORDINATOR\n", em.processID, from)
			em.mu.Lock()
			if em.state == StateElection {
				em.state = StateNormal
			}
			em.mu.Unlock()

		case <-time.After(em.electionTimeout):
			// Ninguém respondeu → sou o maior vivo → venci
			em.mu.Lock()
			if em.state == StateElection {
				em.mu.Unlock()
				em.becomeCoordinator()
			} else {
				em.mu.Unlock()
			}

		case <-done:
			// Eleição encerrada externamente (ex: recebi COORDINATOR)
		}
	}()
}

// ReceiveElectionMessage processa ELECTION recebida de processo com rank menor.
func (em *ElectionManager) ReceiveElectionMessage(from string) {
	fmt.Printf("📥 [%s] ELECTION recebida de %s\n", em.processID, from)
	// Respondo OK: estou vivo e tenho rank maior
	if em.sendOK != nil {
		go em.sendOK(from)
	}
	fmt.Printf("   📤 [%s] OK → %s\n", em.processID, from)
	// Inicio minha própria eleição
	go em.StartElection()
}

// ReceiveOKMessage processa OK (processo maior confirmou estar vivo).
func (em *ElectionManager) ReceiveOKMessage(from string) {
	select {
	case em.okReceived <- from:
	default:
	}
}

// ReceiveCoordinatorMessage processa anúncio de novo coordenador.
func (em *ElectionManager) ReceiveCoordinatorMessage(coordinatorID string) {
	em.mu.Lock()
	defer em.mu.Unlock()

	em.coordinatorID = coordinatorID
	em.state = StateNormal

	if em.electionDone != nil {
		select {
		case <-em.electionDone:
		default:
			close(em.electionDone)
			em.electionDone = nil
		}
	}

	fmt.Printf("👑 [%s] Novo COORDENADOR: %s\n", em.processID, coordinatorID)
}

// becomeCoordinator: este processo venceu a eleição.
func (em *ElectionManager) becomeCoordinator() {
	em.mu.Lock()
	em.state = StateCoordinator
	em.coordinatorID = em.processID
	targets := make([]rankEntry, len(em.processes))
	copy(targets, em.processes)
	em.mu.Unlock()

	fmt.Printf("👑 [%s] SOU O NOVO COORDENADOR!\n", em.processID)

	for _, entry := range targets {
		if entry.id != em.processID {
			fmt.Printf("   📢 [%s] COORDINATOR → %s\n", em.processID, entry.id)
			if em.sendCoordinator != nil {
				go em.sendCoordinator(entry.id)
			}
		}
	}
}

// AddPeer adiciona um novo par (quando regional se registra no sistema).
func (em *ElectionManager) AddPeer(id string, rank int) {
	em.mu.Lock()
	defer em.mu.Unlock()
	for _, p := range em.processes {
		if p.id == id {
			return // já existe
		}
	}
	em.processes = append(em.processes, rankEntry{id: id, rank: rank})
	sort.Slice(em.processes, func(i, j int) bool {
		return em.processes[i].rank > em.processes[j].rank
	})
}

// RemovePeer remove um par da lista (quando confirmado offline).
func (em *ElectionManager) RemovePeer(id string) {
	em.mu.Lock()
	defer em.mu.Unlock()
	newList := em.processes[:0]
	for _, p := range em.processes {
		if p.id != id {
			newList = append(newList, p)
		}
	}
	em.processes = newList
}

// getHigherProcesses retorna processos com rank maior que o atual.
func (em *ElectionManager) getHigherProcesses() []string {
	em.mu.RLock()
	defer em.mu.RUnlock()
	var higher []string
	for _, p := range em.processes {
		// Rank maior → definitivamente "acima"
		if p.rank > em.processRank {
			higher = append(higher, p.id)
			continue
		}
		// Rank igual → desempate por ID lexicográfico (maior ID vence)
		// Evita loop infinito de eleição entre processos com mesmo rank
		if p.rank == em.processRank && p.id > em.processID {
			higher = append(higher, p.id)
		}
	}
	return higher
}

// IsCoordinator retorna se este processo é o coordenador atual.
func (em *ElectionManager) IsCoordinator() bool {
	em.mu.RLock()
	defer em.mu.RUnlock()
	return em.state == StateCoordinator
}

// GetCoordinator retorna ID do coordenador atual.
func (em *ElectionManager) GetCoordinator() string {
	em.mu.RLock()
	defer em.mu.RUnlock()
	return em.coordinatorID
}

// GetState retorna estado atual.
func (em *ElectionManager) GetState() ElectionState {
	em.mu.RLock()
	defer em.mu.RUnlock()
	return em.state
}

// SetCoordinator define coordenador diretamente (usado na inicialização).
func (em *ElectionManager) SetCoordinator(id string) {
	em.mu.Lock()
	defer em.mu.Unlock()
	em.coordinatorID = id
	if id == em.processID {
		em.state = StateCoordinator
	}
}

// GetPeerRank retorna o rank de um peer conhecido. Retorna 0 se não encontrado.
func (em *ElectionManager) GetPeerRank(id string) int {
	em.mu.RLock()
	defer em.mu.RUnlock()
	for _, p := range em.processes {
		if p.id == id {
			return p.rank
		}
	}
	return 0
}
