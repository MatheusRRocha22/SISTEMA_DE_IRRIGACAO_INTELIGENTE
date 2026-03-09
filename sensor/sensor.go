package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"irrigacao-distribuido/shared"
)

// ============================================================================
// SENSOR DE UMIDADE - Processo Independente
// ============================================================================
// Cada sensor é um PROCESSO separado (não thread).
//
// Por que processos e não threads? (Aula 2 - Justificativa)
//   - Isolamento real: falha de um sensor não afeta os outros
//   - Modelo fiel ao real: cada sensor físico está num hardware diferente
//   - Comunicação via sockets TCP/UDP, não memória compartilhada
//   - Sistema operacional garante escalonamento independente
//
// Responsabilidades do sensor (simples, intencionalmente):
//   1. Simular leituras físicas de umidade do solo
//   2. Enviar leituras ao servidor regional via TCP
//   3. Enviar heartbeats ao regional via UDP (fire-and-forget)
//   4. Executar irrigação quando comandado (válvula simulada)
//   5. Solicitar acesso exclusivo (mutex) antes de irrigar
//   6. Reconectar ao próximo regional disponível se o atual cair
//
// O sensor NÃO:
//   - Toma decisões agronômicas (responsabilidade do servidor)
//   - Participa de eleição (responsabilidade dos servidores)
//   - Conhece outros sensores (comunicação sempre via servidor)
// ============================================================================

// ---- Configuração ----------------------------------------------------------

const (
	READ_INTERVAL      = 10 * time.Second
	HEARTBEAT_INTERVAL = 5 * time.Second
	RECONNECT_INTERVAL = 5 * time.Second
	SENSOR_VERSION     = "2.0.0"
	UDP_PORT           = "5001"

	UMIDADE_MIN           = 5.0
	UMIDADE_MAX           = 70.0
	UMIDADE_IDEAL         = 45.0
	UMIDADE_CRITICA_BAIXA = 20.0
	UMIDADE_CRITICA_ALTA  = 65.0
)

// serverList lê a lista de servidores regionais disponíveis.
// O sensor tenta cada um em ordem ao reconectar.
// Configurável via variável de ambiente:
//
//	SERVERS=192.168.1.10:5100,192.168.1.11:5200 go run sensor.go Setor_1
//
// Se não definida, usa localhost:5100.
func serverList() []string {
	if envServers := os.Getenv("SERVERS"); envServers != "" {
		parts := strings.Split(envServers, ",")
		var addrs []string
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				addrs = append(addrs, p)
			}
		}
		if len(addrs) > 0 {
			return addrs
		}
	}
	// Fallback local: regional A na porta 5100, regional B na porta 5200
	return []string{"127.0.0.1:5100", "127.0.0.1:5200"}
}

func udpServerAddr(tcpAddr string) string {
	// Converte endereço TCP (ex: 192.168.1.10:5100) para UDP (porta TCP+1)
	host, _, err := net.SplitHostPort(tcpAddr)
	if err != nil {
		return "127.0.0.1:" + UDP_PORT
	}
	return host + ":" + UDP_PORT
}

// ---- Estruturas ------------------------------------------------------------

type SoilState struct {
	Umidade       float64
	AguaNoSolo    float64
	Irrigando     bool
	TempoRestante time.Duration
}

type Sensor struct {
	mu sync.Mutex

	setor   string
	soil    SoilState
	startAt time.Time
	txCount int64

	// Relógios lógicos
	lamport *shared.LamportClock
	vector  *shared.VectorClock

	// Comunicação TCP (leituras, comandos, mutex)
	conn          net.Conn
	enc           *json.Encoder
	dec           *json.Decoder
	connMu        sync.Mutex
	currentServer string // servidor regional atual
	serverList    []string

	// Comunicação UDP (heartbeats — velocidade > confiabilidade, Aula 6)
	udpConn *net.UDPConn

	// Controle de ciclo de vida
	connected bool
	stopChan  chan struct{}
	wg        sync.WaitGroup

	// Mutex distribuído
	awaitingGrant bool
	grantChan     chan struct{}
}

func NewSensor(setor string, servers []string) *Sensor {
	return &Sensor{
		setor: setor,
		soil: SoilState{
			Umidade: 42.0 + rand.Float64()*10 - 5,
		},
		startAt:    time.Now(),
		lamport:    shared.NewLamportClock(),
		vector:     shared.NewVectorClock(setor),
		serverList: servers,
		stopChan:   make(chan struct{}),
		grantChan:  make(chan struct{}, 1),
	}
}

// ============================================================================
// SIMULAÇÃO FÍSICA DO SOLO
// ============================================================================

func (s *Sensor) atualizarSolo() {
	s.mu.Lock()
	defer s.mu.Unlock()

	// IRRIGAÇÃO: adiciona água ao reservatório superficial
	if s.soil.TempoRestante > 0 {
		s.soil.Irrigando = true
		s.soil.AguaNoSolo += 0.4 // 0.4mm por ciclo de 10s
		s.soil.TempoRestante -= READ_INTERVAL
		if s.soil.TempoRestante <= 0 {
			s.soil.TempoRestante = 0
			s.soil.Irrigando = false
			fmt.Printf("💧 [%s] Irrigação concluída\n", s.setor)
		}
	}

	// INFILTRAÇÃO: taxa menor que entrada → acúmulo visível durante irrigação
	if s.soil.AguaNoSolo > 0 {
		infiltra := min64(0.15, s.soil.AguaNoSolo)
		s.soil.Umidade += infiltra
		s.soil.AguaNoSolo -= infiltra
	}

	// EVAPORAÇÃO: redução natural
	evap := 0.02 + rand.Float64()*0.02
	if s.soil.Irrigando || s.soil.AguaNoSolo > 0 {
		evap *= 0.3
	}
	s.soil.Umidade -= evap
	s.soil.Umidade += (rand.Float64()*0.1 - 0.05)

	if s.soil.Umidade < UMIDADE_MIN {
		s.soil.Umidade = UMIDADE_MIN
	}
	if s.soil.Umidade > UMIDADE_MAX {
		s.soil.Umidade = UMIDADE_MAX
	}
	if s.soil.AguaNoSolo < 0 {
		s.soil.AguaNoSolo = 0
	}
}

func (s *Sensor) iniciarIrrigacao(volumeMM float64, motivo string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	duracao := time.Duration(volumeMM*20) * time.Second
	s.soil.TempoRestante += duracao
	fmt.Printf("💧 [%s] Irrigando: %.2fmm (%.0fs) | motivo: %s\n",
		s.setor, volumeMM, duracao.Seconds(), motivo)
}

// ============================================================================
// COMUNICAÇÃO TCP
// ============================================================================

// connect tenta conectar ao próximo servidor disponível da lista.
// Implementa fallback automático: se o regional atual falhar,
// tenta o próximo da lista (tolerância a falhas de regional).
func (s *Sensor) connect() error {
	servers := s.serverList
	for _, addr := range servers {
		conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
		if err != nil {
			fmt.Printf("   [%s] Regional %s indisponível: %v\n", s.setor, addr, err)
			continue
		}
		s.connMu.Lock()
		if s.conn != nil {
			s.conn.Close()
		}
		s.conn = conn
		s.enc = json.NewEncoder(conn)
		s.dec = json.NewDecoder(bufio.NewReader(conn))
		s.connected = true
		s.currentServer = addr
		s.connMu.Unlock()
		fmt.Printf("✅ [%s] Conectado ao regional %s\n", s.setor, addr)
		return nil
	}
	return fmt.Errorf("nenhum regional disponível em %v", servers)
}

func (s *Sensor) sendMsg(msg *shared.Message) error {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.enc == nil {
		return fmt.Errorf("não conectado")
	}
	// Aplica relógios lógicos antes de enviar
	msg.Lamport = s.lamport.Tick()
	msg.Vector = s.vector.Tick()
	s.txCount++
	return s.enc.Encode(msg)
}

func (s *Sensor) register() error {
	msg := shared.NewMessage(
		shared.TypeEvent,
		"sensor_register",
		"sensor:"+s.setor,
		shared.SensorRegisterPayload{
			Setor:   s.setor,
			Version: SENSOR_VERSION,
		},
	)
	if err := s.sendMsg(msg); err != nil {
		return err
	}
	fmt.Printf("📤 [%s] Registrado no regional %s | L=%d | V=%v\n",
		s.setor, s.currentServer, msg.Lamport, msg.Vector)
	return nil
}

func (s *Sensor) sendReading() error {
	s.atualizarSolo()

	s.mu.Lock()
	payload := shared.SensorReadingPayload{
		Setor:         s.setor,
		Umidade:       s.soil.Umidade,
		AguaNoSolo:    s.soil.AguaNoSolo,
		Irrigando:     s.soil.Irrigando,
		TempoRestante: int64(s.soil.TempoRestante.Seconds()),
	}
	s.mu.Unlock()

	msg := shared.NewMessage(
		shared.TypeEvent,
		"sensor_reading",
		"sensor:"+s.setor,
		payload,
	)
	if err := s.sendMsg(msg); err != nil {
		return err
	}
	fmt.Printf("📤 [%s] Leitura: %.2f%% | agua=%.2fmm | irrig=%v | L=%d | V=%v\n",
		s.setor, payload.Umidade, payload.AguaNoSolo, payload.Irrigando,
		msg.Lamport, msg.Vector)
	return nil
}

// sendHeartbeat via UDP — fire-and-forget
// Heartbeats não precisam de confiabilidade (3 perdas consecutivas = offline).
// UDP elimina overhead de TCP para mensagens de 5 em 5 segundos.
func (s *Sensor) sendHeartbeat() error {
	s.connMu.Lock()
	currentSrv := s.currentServer
	s.connMu.Unlock()

	if currentSrv == "" {
		return nil
	}

	udpAddr := udpServerAddr(currentSrv)
	addr, err := net.ResolveUDPAddr("udp", udpAddr)
	if err != nil {
		return err
	}

	// Lazy init do socket UDP
	if s.udpConn == nil {
		conn, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			return err
		}
		s.udpConn = conn
	}

	_, err = s.udpConn.Write([]byte("sensor:" + s.setor))
	if err != nil {
		s.udpConn.Close()
		s.udpConn = nil
		return err
	}
	return nil
}

// requestMutex solicita acesso exclusivo ao recurso de irrigação.
// O regional coordena o mutex para todos os sensores da sua zona.
// Timestamp Lamport garante ordenação justa (menor ts = maior prioridade).
func (s *Sensor) requestMutex() {
	// Tick() gera evento = avança relógio ANTES de enviar
	ts := s.lamport.Tick()

	s.mu.Lock()
	s.awaitingGrant = true
	s.mu.Unlock()

	fmt.Printf("🔒 [%s] Solicitando MUTEX (ts=%d)...\n", s.setor, ts)

	msg := shared.NewMessage(
		shared.TypeRequest,
		"mutex_request",
		"sensor:"+s.setor,
		shared.MutexPayload{
			ResourceID: "irrigation_valve",
			Timestamp:  ts,
			ProcessID:  s.setor,
		},
	)
	s.sendMsg(msg)
}

func (s *Sensor) releaseMutex() {
	s.mu.Lock()
	s.awaitingGrant = false
	s.mu.Unlock()

	msg := shared.NewMessage(
		shared.TypeEvent,
		"mutex_release",
		"sensor:"+s.setor,
		shared.MutexPayload{
			ResourceID: "irrigation_valve",
			ProcessID:  s.setor,
		},
	)
	s.sendMsg(msg)
	fmt.Printf("🔓 [%s] MUTEX liberado\n", s.setor)
}

// ============================================================================
// RECEBIMENTO DE MENSAGENS
// ============================================================================

func (s *Sensor) receiveLoop() {
	// ============================================================
	// Garantir parada de irrigação ao desconectar
	// ============================================================
	defer func() {
		s.mu.Lock()
		if s.soil.Irrigando {
			s.soil.TempoRestante = 0
			s.soil.Irrigando = false
			fmt.Printf("🛑 [%s] Irrigação PARADA por desconexão\n", s.setor)
		}
		s.mu.Unlock()
		s.wg.Done()
	}()

	for {
		select {
		case <-s.stopChan:
			return
		default:
		}

		s.connMu.Lock()
		dec := s.dec
		s.connMu.Unlock()

		if dec == nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var msg shared.Message
		if err := dec.Decode(&msg); err != nil {
			s.connMu.Lock()
			s.connected = false
			s.connMu.Unlock()
			fmt.Printf("❌ [%s] Regional desconectou: %v\n", s.setor, err)
			// Reconecta no próximo regional disponível
			s.reconnectLoop()
			continue
		}

		// Atualiza relógios ao receber
		if msg.Lamport > 0 {
			s.lamport.Update(msg.Lamport)
		}
		if msg.Vector != nil {
			// Verifica relação causal do comando com estado local
			localVec := s.vector.Get()
			rel := shared.CompareVectors(msg.Vector, localVec)
			if msg.Name == "irrigate" || msg.Name == "stop_irrigate" {
				fmt.Printf("⏱️  [%s] Causalidade cmd '%s': %s | L=%d\n",
					s.setor, msg.Name, rel, msg.Lamport)
			}
			s.vector.Update("regional", msg.Vector)
		}

		s.processMessage(msg)
	}
}

func (s *Sensor) processMessage(msg shared.Message) {
	switch msg.Name {

	case "irrigate":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			break
		}
		volume, _ := payload["volume"].(float64)
		motivo, _ := payload["motivo"].(string)
		fmt.Printf("📥 [%s] CMD irrigate: %.2fmm | L=%d | V=%v\n",
			s.setor, volume, s.lamport.Value(), s.vector.Get())
		s.iniciarIrrigacao(volume, motivo)

	case "stop_irrigate":
		payload, _ := msg.Payload.(map[string]interface{})
		motivo := "servidor"
		if payload != nil {
			if m, ok := payload["motivo"].(string); ok {
				motivo = m
			}
		}
		s.mu.Lock()
		if s.soil.Irrigando || s.soil.TempoRestante > 0 {
			fmt.Printf("🛑 [%s] Irrigação CANCELADA | motivo: %s\n", s.setor, motivo)
			s.soil.TempoRestante = 0
			s.soil.Irrigando = false
		}
		s.mu.Unlock()
		select {
		case s.grantChan <- struct{}{}:
		default:
		}
		go s.releaseMutex()

	case "mutex_grant":
		fmt.Printf("✅ [%s] MUTEX GRANT → irrigando\n", s.setor)
		s.mu.Lock()
		s.awaitingGrant = false
		s.mu.Unlock()
		select {
		case s.grantChan <- struct{}{}:
		default:
		}

	case "redirect":
		// Regional ordena sensor a reconectar em outro endereço
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			break
		}
		newAddr, _ := payload["tcp_addr"].(string)
		reason, _ := payload["reason"].(string)
		if newAddr == "" {
			break
		}
		fmt.Printf("🔀 [%s] REDIRECT para %s | motivo: %s\n", s.setor, newAddr, reason)

		// Cancela mutex pendente antes de reconectar
		// O novo regional não sabe do pedido — sensor vai re-solicitar após reconexão
		s.mu.Lock()
		if s.awaitingGrant {
			fmt.Printf("⚠️  [%s] Cancelando mutex pendente por redirect\n", s.setor)
			s.awaitingGrant = false
			select {
			case s.grantChan <- struct{}{}: // desbloqueia goroutine waitando
			default:
			}
		}
		s.mu.Unlock()

		// Fecha conexão atual e reconecta no novo endereço
		s.connMu.Lock()
		if s.conn != nil {
			s.conn.Close()
		}
		s.connected = false
		// Coloca novo endereço na frente da lista
		newList := []string{newAddr}
		for _, addr := range s.serverList {
			if addr != newAddr {
				newList = append(newList, addr)
			}
		}
		s.serverList = newList
		s.connMu.Unlock()

		go s.reconnectLoop()

	case "rain_event":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			break
		}
		mm, _ := payload["mm"].(float64)
		fmt.Printf("🌧️  [%s] Chuva: %.2fmm\n", s.setor, mm)
		s.mu.Lock()
		s.soil.AguaNoSolo += mm
		s.mu.Unlock()

	default:
		fmt.Printf("📥 [%s] MSG: %s | L=%d\n", s.setor, msg.Name, s.lamport.Value())
	}
}

// ============================================================================
// RECONEXÃO COM FALLBACK
// ============================================================================

func (s *Sensor) reconnectLoop() {
	for {
		select {
		case <-s.stopChan:
			return
		case <-time.After(RECONNECT_INTERVAL):
		}

		fmt.Printf("🔁 [%s] Tentando reconectar (lista: %v)...\n", s.setor, s.serverList)
		if err := s.connect(); err != nil {
			fmt.Printf("   ❌ [%s] %v\n", s.setor, err)
			continue
		}
		if err := s.register(); err != nil {
			fmt.Printf("   ❌ [%s] Falha ao re-registrar: %v\n", s.setor, err)
			continue
		}
		// Recria socket UDP para o novo servidor
		if s.udpConn != nil {
			s.udpConn.Close()
			s.udpConn = nil
		}
		fmt.Printf("✅ [%s] Reconectado!\n", s.setor)
		return
	}
}

// ============================================================================
// CICLO PRINCIPAL: verifica umidade e solicita irrigação com mutex
// ============================================================================

func (s *Sensor) checkAndIrrigate() {
	s.mu.Lock()
	umidade := s.soil.Umidade
	irrigando := s.soil.Irrigando
	awaiting := s.awaitingGrant
	s.mu.Unlock()

	s.connMu.Lock()
	connected := s.connected
	s.connMu.Unlock()

	if irrigando || awaiting || !connected {
		return
	}
	if umidade >= UMIDADE_CRITICA_BAIXA {
		return
	}

	volume := UMIDADE_IDEAL - umidade

	go func() {
		s.requestMutex()

		select {
		case <-s.grantChan:
			s.iniciarIrrigacao(volume, "autonomo_umidade_critica")
			go func() {
				for {
					s.mu.Lock()
					restante := s.soil.TempoRestante
					s.mu.Unlock()
					if restante <= 0 {
						break
					}
					time.Sleep(2 * time.Second)
				}
				s.releaseMutex()
			}()

		case <-time.After(30 * time.Second):
			fmt.Printf("⏱️  [%s] Timeout aguardando mutex\n", s.setor)
			s.mu.Lock()
			s.awaitingGrant = false
			s.mu.Unlock()

		case <-s.stopChan:
			return
		}
	}()
}

// ============================================================================
// MAIN
// ============================================================================

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Uso: go run sensor.go <setor>")
		fmt.Println("Exemplo: go run sensor.go Setor_1")
		fmt.Println()
		fmt.Println("Variáveis de ambiente:")
		fmt.Println("  SERVERS=192.168.1.10:5100,192.168.1.11:5200  (lista de regionais)")
		return
	}

	setor := os.Args[1]
	rand.Seed(time.Now().UnixNano() + int64(len(setor)))

	servers := serverList()
	sensor := NewSensor(setor, servers)

	fmt.Printf("🌱 Sensor %s iniciando...\n", setor)
	fmt.Printf("   Regionais: %v\n", servers)

	// Conecta ao primeiro regional disponível
	for {
		if err := sensor.connect(); err != nil {
			fmt.Printf("❌ [%s] %v (tentando em %v)\n", setor, err, RECONNECT_INTERVAL)
			select {
			case <-time.After(RECONNECT_INTERVAL):
			case <-sensor.stopChan:
				return
			}
			continue
		}
		break
	}

	if err := sensor.register(); err != nil {
		fmt.Printf("❌ [%s] Falha ao registrar: %v\n", setor, err)
		return
	}

	// Goroutine de recebimento
	sensor.wg.Add(1)
	go sensor.receiveLoop()

	readTicker := time.NewTicker(READ_INTERVAL)
	hbTicker := time.NewTicker(HEARTBEAT_INTERVAL)
	irrigTicker := time.NewTicker(READ_INTERVAL)

	defer readTicker.Stop()
	defer hbTicker.Stop()
	defer irrigTicker.Stop()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	fmt.Printf("✅ [%s] Online e monitorando...\n\n", setor)

	for {
		select {
		case <-readTicker.C:
			if err := sensor.sendReading(); err != nil {
				fmt.Printf("❌ [%s] Erro ao enviar leitura: %v\n", setor, err)
			}

		case <-hbTicker.C:
			sensor.sendHeartbeat() // UDP: ignora erro

		case <-irrigTicker.C:
			sensor.checkAndIrrigate()

		case <-sigChan:
			fmt.Printf("\n🛑 [%s] Encerrando...\n", setor)
			close(sensor.stopChan)
			sensor.connMu.Lock()
			if sensor.conn != nil {
				sensor.conn.Close()
			}
			sensor.connMu.Unlock()
			if sensor.udpConn != nil {
				sensor.udpConn.Close()
			}
			sensor.wg.Wait()
			fmt.Printf("✅ [%s] Encerrado.\n", setor)
			return
		}
	}
}

func min64(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
