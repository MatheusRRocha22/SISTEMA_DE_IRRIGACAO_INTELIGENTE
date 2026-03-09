package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"irrigacao-distribuido/cache"
	"irrigacao-distribuido/redisstore"
	"irrigacao-distribuido/shared"
)

// redisCtx é o contexto global para operações Redis no regional.
var redisCtx = context.Background()

// ============================================================================
// SERVIDOR REGIONAL - Coordenador de Zona
// ============================================================================
// Responsabilidades:
//   1. Receber leituras dos sensores locais (TCP)
//   2. Receber heartbeats dos sensores (UDP)
//   3. Coordenar mutex de irrigação local (Ricart-Agrawala)
//   4. Consultar previsão meteorológica da sua própria zona (LAT/LON)
//   5. Consultar previsão das zonas migradas (lat/lon da zona de origem)
//   6. Enviar resumo rico (leituras + previsões) ao comandante
//   7. Executar ordens de irrigação do comandante
//   8. Detectar falha do comandante → iniciar eleição → assumir Commander Duties
//   9. Ao voltar online após falha → anunciar recuperação e retomar setores
//
// Commander Duties (ativados quando eleito):
//   - Abre porta TCP adicional (:5000) para outros regionais conectarem
//   - Executa workflowGlobal() usando as previsões dos resumos recebidos
//   - Faz relay de eleição entre regionais
//   - Migra setores quando outro regional cai
//   - Devolve setores ao regional que volta
//   - Quando o comandante real volta → cede liderança graciosamente
//
// Variáveis de ambiente:
//   REGION_ID=A          → identificador desta zona
//   TCP_PORT=5100        → porta TCP para sensores
//   UDP_PORT=5101        → porta UDP para heartbeats
//   HTTP_PORT=8081       → porta da API local
//   COMMANDER=127.0.0.1:5000  → endereço do comandante
//   RANK=1               → rank para eleição (maior = mais prioritário)
//   LAT=-18.70           → latitude desta zona
//   LON=-47.48           → longitude desta zona
// ============================================================================

var (
	regionID      = getEnv("REGION_ID", "A")
	tcpPort       = getEnv("TCP_PORT", "5100")
	udpPort       = getEnv("UDP_PORT", "5101")
	httpPort      = getEnv("HTTP_PORT", "8081")
	commanderAddr = getEnv("COMMANDER", "127.0.0.1:5000")
	regionRank, _ = strconv.Atoi(getEnv("RANK", "1"))
	regionLat, _  = strconv.ParseFloat(getEnv("LAT", "-18.73"), 64)
	regionLon, _  = strconv.ParseFloat(getEnv("LON", "-47.50"), 64)
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

const (
	UMIDADE_IDEAL         = 45.0
	UMIDADE_CRITICA_BAIXA = 20.0
	UMIDADE_CRITICA_ALTA  = 65.0
	HIST_MAX              = 50
	EVENTS_MAX            = 200
	SUMMARY_INTERVAL      = 15 * time.Second
	COMMANDER_HB_INTERVAL = 5 * time.Second
	COMMANDER_TIMEOUT     = 20 * time.Second
	WEATHER_INTERVAL      = 10 * time.Minute
	SUMMARY_WINDOW        = 60 * time.Second
	WORKFLOW_INTERVAL     = 30 * time.Second
)

// ---- Tipos -----------------------------------------------------------------

type SensorReading struct {
	Setor         string  `json:"setor"`
	Umidade       float64 `json:"umidade"`
	AguaNoSolo    float64 `json:"agua_no_solo"`
	Irrigando     bool    `json:"irrigando"`
	TempoRestante int64   `json:"tempo_restante"`
	Timestamp     string  `json:"timestamp"`
}

type SensorInfo struct {
	Setor       string         `json:"setor"`
	Status      string         `json:"status"`
	LastReading *SensorReading `json:"last_reading,omitempty"`
	ConnectedAt time.Time      `json:"connected_at"`
	// Zona geográfica original do setor (pode diferir de regionID se migrado)
	ZonaOrigem  string `json:"zona_origem"`
	conn        net.Conn
	LastVector  map[string]int `json:"-"`
	LastLamport int            `json:"-"`
}

type Event struct {
	ID      int64                  `json:"id"`
	Time    time.Time              `json:"time"`
	Type    string                 `json:"type"`
	Details map[string]interface{} `json:"details"`
}

// ZoneForecast guarda a última previsão para uma zona geográfica específica.
// Um regional pode gerenciar múltiplas zonas após migrações.
type ZoneForecast struct {
	Lat       float64
	Lon       float64
	ZonaID    string // ex: "A", "migrated_B"
	Forecast  shared.WeatherForecast
	UpdatedAt time.Time
}

// RegionSnapshot guarda estado de um regional (usado pelo Commander Duties)
type RegionSnapshot struct {
	RegionID string
	TCPAddr  string
	Rank     int
	Status   string
	LastSeen time.Time
	Lat      float64
	Lon      float64
	Sectors  map[string]*SectorSnapshot
	conn     net.Conn
	enc      *json.Encoder
}

type SectorSnapshot struct {
	Setor      string
	Umidade    float64
	Irrigando  bool
	Status     string
	UpdatedAt  time.Time
	ZonaOrigem string
	// Previsão mais recente do comandante para esta zona
	Forecast *shared.WeatherForecast
}

// ---- Estado Global ---------------------------------------------------------

var (
	sensorsMu sync.RWMutex
	sensors   = make(map[string]*SensorInfo)

	historicoMu sync.Mutex
	historico   = make(map[string][]SensorReading)

	eventsMu sync.Mutex
	events   []Event
	eventSeq int64

	// Previsões por zona — própria + migradas
	forecastsMu   sync.RWMutex
	zoneForecasts = make(map[string]*ZoneForecast) // key = zonaID

	lamport = shared.NewLamportClock()
	vector  = shared.NewVectorClock("regional:" + regionID)

	mutexCoord   MutexCoordinatorIface
	electionMgr  *shared.ElectionManager
	heartbeatMgr *shared.HeartbeatMonitor

	// Conexão com o comandante (ou coordenador temporário)
	commanderConn        net.Conn
	commanderEnc         *json.Encoder
	commanderMu          sync.Mutex
	commanderOnline      bool
	currentCommanderAddr string // endereço atual (pode mudar quando regional eleito)

	lastCommanderHB   time.Time
	lastCommanderHBMu sync.Mutex

	// Setores originais deste regional (antes de qualquer migração)
	// Usado para reivindicar setores ao voltar online após falha
	originalSectorsMu sync.RWMutex
	originalSectors   []string

	// ---- Commander Duties -----------------------------------------------
	// Ativado quando este regional vence a eleição e assume o papel do comandante

	commanderDutiesActive bool
	commanderDutiesMu     sync.Mutex

	// Regionais conhecidos (usado pelo Commander Duties)
	knownRegionsMu sync.RWMutex
	knownRegions   = make(map[string]*RegionSnapshot)

	// peerRegions guarda TCPAddr de todos os regionais conhecidos.
	// Populado quando o comandante anuncia outros regionais ou via region_register.
	// Usado para comunicação direta durante eleição (sem passar pelo comandante).
	peerRegionsMu sync.RWMutex
	peerRegions   = make(map[string]string) // regionID → TCPAddr

	// Listener TCP extra na porta do comandante (aberto quando eleito)
	commanderListener net.Listener
)

// ============================================================================
// UTILITÁRIOS
// ============================================================================

func round2(x float64) float64 { return math.Round(x*100) / 100 }

func pushEvent(evType string, details map[string]interface{}) {
	eventsMu.Lock()
	defer eventsMu.Unlock()
	eventSeq++
	ev := Event{ID: eventSeq, Time: time.Now(), Type: evType, Details: details}
	events = append(events, ev)
	if len(events) > EVENTS_MAX {
		events = events[len(events)-EVENTS_MAX:]
	}
	detail := ""
	for k, v := range details {
		detail += fmt.Sprintf(" %s=%v", k, v)
	}
	fmt.Printf("📋 [%s] EVENT [%s]%s\n", regionID, evType, detail)

	// FASE 2: persiste no Redis (falha silenciosa)
	redisstore.PushEvent(redisCtx, "regional:"+regionID, evType, details)
	// FASE 6: publica no stream de eventos para dashboard
	redisstore.PublishEventStream(redisCtx, "regional:"+regionID, evType, details)
}

func toFloat64(v interface{}) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	}
	return 0
}

func sendToSensor(setor string, msg *shared.Message) error {
	sensorsMu.RLock()
	info, ok := sensors[setor]
	sensorsMu.RUnlock()
	if !ok || info.conn == nil {
		return fmt.Errorf("sensor %s não encontrado", setor)
	}
	msg.Lamport = lamport.Tick()
	msg.Vector = vector.Tick()
	return json.NewEncoder(info.conn).Encode(msg)
}

// ============================================================================
// PREVISÃO METEOROLÓGICA POR ZONA
// ============================================================================

type FloatAuto float64

func (f *FloatAuto) UnmarshalJSON(b []byte) error {
	var num float64
	if err := json.Unmarshal(b, &num); err == nil {
		*f = FloatAuto(num)
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		if v, err2 := strconv.ParseFloat(s, 64); err2 == nil {
			*f = FloatAuto(v)
			return nil
		}
	}
	return fmt.Errorf("FloatAuto: valor inválido %s", string(b))
}

// fetchWeather busca a previsão para uma lat/lon específica.
// FASE 1: Verifica cache Redis antes de chamar a API externa.
func fetchWeather(lat, lon float64, zonaID string) (shared.WeatherForecast, error) {
	// FASE 1 — Verifica cache Redis primeiro
	if fc, hit := cache.GetForecast(redisCtx, lat, lon); hit {
		// Cache hit: atualiza zonaID local e retorna imediatamente
		fc.OrigemZona = zonaID
		forecastsMu.Lock()
		zoneForecasts[zonaID] = &ZoneForecast{
			Lat:       lat,
			Lon:       lon,
			ZonaID:    zonaID,
			Forecast:  fc,
			UpdatedAt: time.Now(),
		}
		forecastsMu.Unlock()
		return fc, nil
	}

	url := fmt.Sprintf(
		"https://api.open-meteo.com/v1/forecast?latitude=%f&longitude=%f&hourly=precipitation_probability,precipitation&forecast_days=1",
		lat, lon,
	)
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return shared.WeatherForecast{}, err
	}
	defer resp.Body.Close()

	var raw struct {
		Hourly struct {
			Time  []string    `json:"time"`
			Prob  []FloatAuto `json:"precipitation_probability"`
			Chuva []FloatAuto `json:"precipitation"`
		} `json:"hourly"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return shared.WeatherForecast{}, err
	}

	maxHoras := 6
	if len(raw.Hourly.Chuva) < maxHoras {
		maxHoras = len(raw.Hourly.Chuva)
	}
	total := 0.0
	vaiChover := false
	for i := 0; i < maxHoras; i++ {
		total += float64(raw.Hourly.Chuva[i])
		if float64(raw.Hourly.Prob[i]) > 50 {
			vaiChover = true
		}
	}
	intens := "nenhuma"
	media := total / float64(maxHoras)
	switch {
	case media > 5:
		intens = "forte"
	case media > 1:
		intens = "moderada"
	case media > 0.1:
		intens = "fraca"
	}

	forecast := shared.WeatherForecast{
		Lat:         lat,
		Lon:         lon,
		VaiChover:   vaiChover,
		Intensidade: intens,
		TotalChuva:  round2(total),
		FetchedAt:   time.Now(),
		OrigemZona:  zonaID,
	}

	forecastsMu.Lock()
	zoneForecasts[zonaID] = &ZoneForecast{
		Lat:       lat,
		Lon:       lon,
		ZonaID:    zonaID,
		Forecast:  forecast,
		UpdatedAt: time.Now(),
	}
	forecastsMu.Unlock()

	// FASE 1: salva no cache Redis para compartilhamento entre regionais
	cache.SetForecast(redisCtx, forecast)

	fmt.Printf("🌤️  [Regional %s] Previsão zona %s: %s (%.1fmm, vai_chover=%v)\n",
		regionID, zonaID, intens, total, vaiChover)
	return forecast, nil
}

// refreshAllForecasts atualiza previsões de todas as zonas gerenciadas.
func refreshAllForecasts() {
	// Zona própria
	if _, err := fetchWeather(regionLat, regionLon, regionID); err != nil {
		fmt.Printf("⚠️  [Regional %s] Previsão própria falhou: %v\n", regionID, err)
	}
	// Zonas migradas
	forecastsMu.RLock()
	zonas := make([]*ZoneForecast, 0, len(zoneForecasts))
	for _, zf := range zoneForecasts {
		if zf.ZonaID != regionID {
			zonas = append(zonas, zf)
		}
	}
	forecastsMu.RUnlock()

	for _, zf := range zonas {
		if _, err := fetchWeather(zf.Lat, zf.Lon, zf.ZonaID); err != nil {
			fmt.Printf("⚠️  [Regional %s] Previsão zona migrada %s falhou: %v\n",
				regionID, zf.ZonaID, err)
		}
	}
}

// startWeatherLoop inicia atualização periódica de previsões.
func startWeatherLoop() {
	go func() {
		refreshAllForecasts()
		ticker := time.NewTicker(WEATHER_INTERVAL)
		defer ticker.Stop()
		for range ticker.C {
			refreshAllForecasts()
		}
	}()
}

// getAllForecasts retorna snapshot de todas as previsões atuais.
func getAllForecasts() []shared.WeatherForecast {
	forecastsMu.RLock()
	defer forecastsMu.RUnlock()
	out := make([]shared.WeatherForecast, 0, len(zoneForecasts))
	for _, zf := range zoneForecasts {
		out = append(out, zf.Forecast)
	}
	return out
}

// ============================================================================
// COMUNICAÇÃO COM O COMANDANTE
// ============================================================================

func connectToCommander(addr string) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	commanderMu.Lock()
	if commanderConn != nil {
		commanderConn.Close()
	}
	commanderConn = conn
	commanderEnc = json.NewEncoder(conn)
	commanderOnline = true
	currentCommanderAddr = addr
	commanderMu.Unlock()

	lastCommanderHBMu.Lock()
	lastCommanderHB = time.Now()
	lastCommanderHBMu.Unlock()

	fmt.Printf("✅ [Regional %s] Conectado ao comandante %s\n", regionID, addr)
	return nil
}

func sendToCommander(msg *shared.Message) error {
	commanderMu.Lock()
	defer commanderMu.Unlock()
	if commanderEnc == nil {
		return fmt.Errorf("comandante não conectado")
	}
	msg.Lamport = lamport.Tick()
	msg.Vector = vector.Tick()
	return commanderEnc.Encode(msg)
}

func registerWithCommander() error {
	originalSectorsMu.RLock()
	orig := make([]string, len(originalSectors))
	copy(orig, originalSectors)
	originalSectorsMu.RUnlock()

	msg := shared.NewMessage(
		shared.TypeEvent,
		"region_register",
		"regional:"+regionID,
		shared.RegionRegisterPayload{
			RegionID: regionID,
			Sectors:  orig,
			TCPAddr:  getLocalIP() + ":" + tcpPort,
			Rank:     regionRank,
			Lat:      regionLat,
			Lon:      regionLon,
		},
	)
	return sendToCommander(msg)
}

// announceRecovery informa o coordenador atual que este regional voltou online.
// O coordenador deverá devolver os setores que foram migrados durante a ausência.
func announceRecovery() {
	originalSectorsMu.RLock()
	claimed := make([]string, len(originalSectors))
	copy(claimed, originalSectors)
	originalSectorsMu.RUnlock()

	msg := shared.NewMessage(
		shared.TypeEvent,
		"region_recovered",
		"regional:"+regionID,
		shared.RegionRecoveredPayload{
			RegionID:       regionID,
			TCPAddr:        getLocalIP() + ":" + tcpPort,
			Rank:           regionRank,
			Lat:            regionLat,
			Lon:            regionLon,
			ClaimedSectors: claimed,
		},
	)
	if err := sendToCommander(msg); err != nil {
		fmt.Printf("⚠️  [Regional %s] Falha ao anunciar recuperação: %v\n", regionID, err)
	} else {
		fmt.Printf("📢 [Regional %s] Recuperação anunciada (setores: %v)\n", regionID, claimed)
		pushEvent("RECOVERY_ANNOUNCED", map[string]interface{}{
			"claimed_sectors": claimed,
		})
	}
}

// sendSummary envia resumo periódico ao comandante com previsões embutidas.
func sendSummary() {
	sensorsMu.RLock()
	var summaries []shared.SectorSummary
	for setor, info := range sensors {
		s := shared.SectorSummary{
			Setor:      setor,
			Status:     info.Status,
			ZonaOrigem: info.ZonaOrigem,
		}
		if info.LastReading != nil {
			s.Umidade = info.LastReading.Umidade
			s.Irrigando = info.LastReading.Irrigando
		}
		summaries = append(summaries, s)
	}
	onlineCount := 0
	offlineCount := 0
	for _, info := range sensors {
		if info.Status == "online" {
			onlineCount++
		} else {
			offlineCount++
		}
	}
	sensorsMu.RUnlock()

	msg := shared.NewMessage(
		shared.TypeEvent,
		"region_summary",
		"regional:"+regionID,
		shared.RegionSummaryPayload{
			RegionID:       regionID,
			Sectors:        summaries,
			MutexHolder:    mutexCoord.Holder(),
			OnlineSensors:  onlineCount,
			OfflineSensors: offlineCount,
			Forecasts:      getAllForecasts(),
		},
	)
	if err := sendToCommander(msg); err != nil {
		fmt.Printf("⚠️  [Regional %s] Falha ao enviar resumo: %v\n", regionID, err)
	}
}

// commanderReceiveLoop recebe mensagens do comandante.
func commanderReceiveLoop() {
	for {
		commanderMu.Lock()
		conn := commanderConn
		commanderMu.Unlock()

		if conn == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		dec := json.NewDecoder(bufio.NewReader(conn))
		for {
			var msg shared.Message
			if err := dec.Decode(&msg); err != nil {
				fmt.Printf("❌ [Regional %s] Comandante desconectou: %v\n", regionID, err)
				commanderMu.Lock()
				commanderOnline = false
				commanderConn = nil
				commanderEnc = nil
				commanderMu.Unlock()
				go electionMgr.StartElection()
				break
			}
			if msg.Lamport > 0 {
				lamport.Update(msg.Lamport)
			}
			if msg.Vector != nil {
				vector.Update(msg.Source, msg.Vector)
			}
			lastCommanderHBMu.Lock()
			lastCommanderHB = time.Now()
			lastCommanderHBMu.Unlock()
			dispatchCommanderMsg(msg)
		}
		reconnectToCommander()
	}
}

func reconnectToCommander() {
	for {
		time.Sleep(5 * time.Second)

		// Se este regional é o coordenador, não tenta reconectar
		commanderDutiesMu.Lock()
		isCoord := commanderDutiesActive
		commanderDutiesMu.Unlock()
		if isCoord {
			return
		}

		// Se a eleição está em andamento, aguarda resultado
		if electionMgr.GetState().String() == "election" {
			continue
		}

		addr := commanderAddr
		commanderMu.Lock()
		if currentCommanderAddr != "" {
			addr = currentCommanderAddr
		}
		commanderMu.Unlock()

		fmt.Printf("🔁 [Regional %s] Tentando reconectar ao comandante %s...\n", regionID, addr)
		if err := connectToCommander(addr); err != nil {
			fmt.Printf("   ❌ %v\n", err)
			continue
		}
		if err := registerWithCommander(); err != nil {
			fmt.Printf("   ❌ Falha ao registrar: %v\n", err)
			continue
		}

		// Anuncia recuperação — o coordenador vai devolver setores migrados
		go announceRecovery()

		// Verifica se o coordenador atual é um regional com rank menor
		// Se sim, inicia eleição para reassumir a liderança
		currentCoord := electionMgr.GetCoordinator()
		if currentCoord != "commander" && currentCoord != "" {
			coordRank := electionMgr.GetPeerRank(currentCoord)
			if regionRank > coordRank {
				fmt.Printf("🗳️  [Regional %s] Coordenador atual %s tem rank %d menor que meu rank %d → iniciando eleição\n",
					regionID, currentCoord, coordRank, regionRank)
				go electionMgr.StartElection()
			}
		}

		if electionMgr.IsCoordinator() {
			fmt.Printf("🔄 [Regional %s] Comandante voltou — cedendo liderança\n", regionID)
			deactivateCommanderDuties()
		}
		return
	}
}

func watchCommanderHeartbeat() {
	ticker := time.NewTicker(COMMANDER_HB_INTERVAL)
	defer ticker.Stop()
	for range ticker.C {
		commanderDutiesMu.Lock()
		isCoord := commanderDutiesActive
		commanderDutiesMu.Unlock()
		if isCoord {
			continue // sou o coordenador, não monitoro ninguém
		}

		msg := shared.NewMessage(shared.TypeEvent, "heartbeat_regional",
			"regional:"+regionID,
			shared.HeartbeatPayload{Status: "alive"})
		if err := sendToCommander(msg); err != nil {
			lastCommanderHBMu.Lock()
			last := lastCommanderHB
			lastCommanderHBMu.Unlock()
			if time.Since(last) > COMMANDER_TIMEOUT {
				fmt.Printf("⚠️  [Regional %s] Comandante sem resposta há %v → eleição\n",
					regionID, time.Since(last).Round(time.Second))
				go electionMgr.StartElection()
			}
		}
	}
}

func dispatchCommanderMsg(msg shared.Message) {
	switch msg.Name {

	case "global_irrigate":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		setor, _ := payload["setor"].(string)
		volume := toFloat64(payload["volume"])
		motivo, _ := payload["motivo"].(string)
		fmt.Printf("📥 [Regional %s] global_irrigate → %s %.2fmm\n", regionID, setor, volume)
		cmd := shared.NewMessage(shared.TypeCommand, "irrigate", "regional:"+regionID,
			shared.IrrigatePayload{Volume: volume, Motivo: motivo})
		cmd.Target = setor
		if err := sendToSensor(setor, cmd); err != nil {
			fmt.Printf("   ❌ Sensor %s: %v\n", setor, err)
		}
		pushEvent("GLOBAL_IRRIGATE_RECEIVED", map[string]interface{}{
			"setor": setor, "volume": volume, "motivo": motivo,
		})

	case "global_stop_irrigate":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		setor, _ := payload["setor"].(string)
		motivo, _ := payload["motivo"].(string)
		fmt.Printf("📥 [Regional %s] global_stop_irrigate → %s\n", regionID, setor)
		cmd := shared.NewMessage(shared.TypeCommand, "stop_irrigate", "regional:"+regionID,
			map[string]interface{}{"motivo": motivo})
		cmd.Target = setor
		sendToSensor(setor, cmd)

	case "sector_migrate":
		// Comandante migra setores de outro regional para cá
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		from, _ := payload["from_region"].(string)
		sectorsRaw, _ := payload["sectors"].([]interface{})
		originLat := toFloat64(payload["origin_lat"])
		originLon := toFloat64(payload["origin_lon"])
		sensorFallback, _ := payload["sensor_fallback"].(string)

		fmt.Printf("📦 [Regional %s] Recebendo %d setores de Regional %s\n",
			regionID, len(sectorsRaw), from)
		fmt.Printf("   📍 Zona origem: lat=%.4f lon=%.4f → consultando previsão própria\n",
			originLat, originLon)

		for _, s := range sectorsRaw {
			setor := fmt.Sprintf("%v", s)
			sensorsMu.Lock()
			if _, exists := sensors[setor]; !exists {
				sensors[setor] = &SensorInfo{
					Setor:       setor,
					Status:      "migrated",
					ConnectedAt: time.Now(),
					ZonaOrigem:  "migrated_from_" + from,
				}
			} else {
				sensors[setor].ZonaOrigem = "migrated_from_" + from
			}
			sensorsMu.Unlock()
			heartbeatMgr.Register(setor)
			fmt.Printf("   ✅ Setor %s registrado (fallback: %s)\n", setor, sensorFallback)
		}

		// Registra nova zona para consulta meteorológica separada
		zonaID := "migrated_from_" + from
		forecastsMu.Lock()
		if _, exists := zoneForecasts[zonaID]; !exists {
			zoneForecasts[zonaID] = &ZoneForecast{
				Lat:    originLat,
				Lon:    originLon,
				ZonaID: zonaID,
			}
		}
		forecastsMu.Unlock()

		// Busca previsão da zona migrada imediatamente
		go func() {
			if _, err := fetchWeather(originLat, originLon, zonaID); err != nil {
				fmt.Printf("⚠️  Previsão zona migrada %s falhou: %v\n", zonaID, err)
			}
		}()

		pushEvent("SECTORS_MIGRATED", map[string]interface{}{
			"from": from, "count": len(sectorsRaw),
			"origin_lat": originLat, "origin_lon": originLon,
		})

	case "sector_return":
		// Comandante ordena devolver setores ao regional que voltou
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		toRegion, _ := payload["to_region"].(string)
		sectorsRaw, _ := payload["sectors"].([]interface{})
		toAddr, _ := payload["to_tcp_addr"].(string)

		fmt.Printf("📤 [Regional %s] Devolvendo %d setores ao Regional %s (%s)\n",
			regionID, len(sectorsRaw), toRegion, toAddr)

		for _, s := range sectorsRaw {
			setor := fmt.Sprintf("%v", s)

			// Notifica o sensor para reconectar no regional original
			// antes de remover do registro local
			if toAddr != "" {
				redirect := shared.NewMessage(shared.TypeCommand, "redirect",
					"regional:"+regionID,
					map[string]interface{}{
						"tcp_addr": toAddr,
						"reason":   "sector_returned_to_" + toRegion,
					})
				if err := sendToSensor(setor, redirect); err != nil {
					fmt.Printf("   ⚠️  Não conseguiu redirecionar sensor %s: %v\n", setor, err)
				} else {
					fmt.Printf("   🔀 Sensor %s redirecionado para %s\n", setor, toAddr)
				}
			}

			// Aguarda um instante para o sensor processar o redirect
			// antes de remover do registro (evita leitura orphan)
			time.Sleep(500 * time.Millisecond)

			sensorsMu.Lock()
			delete(sensors, setor)
			sensorsMu.Unlock()
			heartbeatMgr.Unregister(setor)
			redisstore.HeartbeatUnregister(redisCtx, "regional:"+regionID, setor)
		}

		// Remove zona migrada das previsões
		zonaID := "migrated_from_" + toRegion
		forecastsMu.Lock()
		delete(zoneForecasts, zonaID)
		forecastsMu.Unlock()

		pushEvent("SECTORS_RETURNED", map[string]interface{}{
			"to_region": toRegion, "count": len(sectorsRaw),
		})

	case "commander_duties_activate":
		// Um regional eleito nos informa seu novo endereço
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		newAddr, _ := payload["new_commander_addr"].(string)
		newID, _ := payload["new_commander_id"].(string)
		newRegionID := strings.TrimPrefix(newID, "regional:")
		fmt.Printf("📢 [Regional %s] Novo coordenador: %s em %s\n", regionID, newID, newAddr)

		// Salva TCPAddr do novo coordenador nos peers conhecidos
		if newRegionID != "" && newAddr != "" {
			peerRegionsMu.Lock()
			peerRegions[newRegionID] = newAddr
			peerRegionsMu.Unlock()
		}
		// Reconecta no novo endereço
		commanderMu.Lock()
		currentCommanderAddr = newAddr
		commanderMu.Unlock()
		go func() {
			time.Sleep(2 * time.Second)
			if err := connectToCommander(newAddr); err != nil {
				fmt.Printf("⚠️  Falha ao conectar no novo coordenador: %v\n", err)
				return
			}
			registerWithCommander()
			announceRecovery()
		}()

	case "election":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		from, _ := payload["candidate_id"].(string)
		electionMgr.ReceiveElectionMessage(from)

	case "election_ok":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		from, _ := payload["candidate_id"].(string)
		electionMgr.ReceiveOKMessage(from)

	case "coordinator":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		coord, _ := payload["candidate_id"].(string)
		electionMgr.ReceiveCoordinatorMessage(coord)
		// Se o coordenador é o comandante real voltando, cede liderança
		if coord == "commander" {
			commanderDutiesMu.Lock()
			wasActive := commanderDutiesActive
			commanderDutiesMu.Unlock()
			if wasActive {
				fmt.Printf("🔄 [Regional %s] Comandante real voltou → cedendo liderança\n", regionID)
				deactivateCommanderDuties()
			}
		}

	case "peer_info":
		// Comandante nos informa sobre outro regional — salva para eleição direta
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		peerID, _ := payload["region_id"].(string)
		peerTCP, _ := payload["tcp_addr"].(string)
		peerRank := int(toFloat64(payload["rank"]))
		if peerID != "" && peerTCP != "" {
			peerRegionsMu.Lock()
			peerRegions[peerID] = peerTCP
			peerRegionsMu.Unlock()
			electionMgr.AddPeer("regional:"+peerID, peerRank)
			fmt.Printf("📋 [Regional %s] Peer registrado: %s em %s (rank=%d)\n",
				regionID, peerID, peerTCP, peerRank)
		}

	case "heartbeat_ack":
		lastCommanderHBMu.Lock()
		lastCommanderHB = time.Now()
		lastCommanderHBMu.Unlock()

	default:
		fmt.Printf("📥 [Regional %s] MSG do comandante: %s\n", regionID, msg.Name)
	}
}

// ============================================================================
// COMMANDER DUTIES — Ativados quando este regional é eleito coordenador
// ============================================================================

// activateCommanderDuties é chamado quando este regional vence a eleição.
// Abre porta TCP na porta do comandante, inicia workflow, notifica outros regionais.
func activateCommanderDuties() {
	commanderDutiesMu.Lock()
	if commanderDutiesActive {
		commanderDutiesMu.Unlock()
		return
	}
	commanderDutiesActive = true
	commanderDutiesMu.Unlock()

	myAddr := getLocalIP() + ":" + getEnv("COMMANDER_PORT", "5000")
	fmt.Printf("\n👑 [Regional %s] COMMANDER DUTIES ATIVADAS em %s\n", regionID, myAddr)
	pushEvent("COMMANDER_DUTIES_ACTIVATED", map[string]interface{}{
		"addr": myAddr,
	})

	// Inicia previsões globais (esta zona já tem, mas precisa gerenciar as demais)
	go startWorkflowGlobal()

	// Abre porta TCP para outros regionais conectarem aqui
	go func() {
		ln, err := net.Listen("tcp", ":"+getEnv("COMMANDER_PORT", "5000"))
		if err != nil {
			fmt.Printf("⚠️  [Commander Duties] Não foi possível abrir porta 5000: %v\n", err)
			return
		}
		commanderListener = ln
		fmt.Printf("🔌 [Commander Duties] Aguardando regionais em :%s\n", getEnv("COMMANDER_PORT", "5000"))

		// Notifica todos os regionais conhecidos do novo endereço
		notifyPayload := shared.CommanderDutiesPayload{
			NewCommanderID:   "regional:" + regionID,
			NewCommanderAddr: myAddr,
			Reason:           "commander_failed",
		}
		knownRegionsMu.RLock()
		for _, ri := range knownRegions {
			if ri.Status == "online" && ri.enc != nil {
				notif := shared.NewMessage(shared.TypeEvent, "commander_duties_activate",
					"regional:"+regionID, notifyPayload)
				ri.enc.Encode(notif)
			}
		}
		knownRegionsMu.RUnlock()

		for {
			conn, err := ln.Accept()
			if err != nil {
				commanderDutiesMu.Lock()
				active := commanderDutiesActive
				commanderDutiesMu.Unlock()
				if !active {
					return // desativado graciosamente
				}
				fmt.Printf("⚠️  [Commander Duties] Accept error: %v\n", err)
				return
			}
			go handleRegionConnAsCommander(conn)
		}
	}()
}

// deactivateCommanderDuties é chamado quando o comandante real volta.
func deactivateCommanderDuties() {
	commanderDutiesMu.Lock()
	commanderDutiesActive = false
	commanderDutiesMu.Unlock()

	if commanderListener != nil {
		commanderListener.Close()
		commanderListener = nil
	}

	// Limpa estado do Commander Duties para não usar dados antigos
	// se assumir novamente no futuro
	knownRegionsMu.Lock()
	knownRegions = make(map[string]*RegionSnapshot)
	knownRegionsMu.Unlock()

	peerRegionsMu.Lock()
	peerRegions = make(map[string]string)
	peerRegionsMu.Unlock()

	pushEvent("COMMANDER_DUTIES_DEACTIVATED", map[string]interface{}{
		"reason": "real_commander_returned",
	})
	fmt.Printf("✅ [Regional %s] Commander Duties desativadas — comandante real voltou\n", regionID)
}

// handleRegionConnAsCommander processa conexão de regional quando exercendo papel de comandante.
func handleRegionConnAsCommander(conn net.Conn) {
	defer func() {
		conn.Close()
		addr := conn.RemoteAddr().String()
		knownRegionsMu.Lock()
		for id, ri := range knownRegions {
			if ri.conn != nil && ri.conn.RemoteAddr().String() == addr {
				ri.Status = "offline"
				ri.conn = nil
				ri.enc = nil
				fmt.Printf("❌ [Commander Duties] Regional %s desconectou\n", id)
				go cdDetectRegionalFailure(id)
				break
			}
		}
		knownRegionsMu.Unlock()
	}()

	dec := json.NewDecoder(bufio.NewReader(conn))
	for {
		var msg shared.Message
		if err := dec.Decode(&msg); err != nil {
			return
		}
		if msg.Lamport > 0 {
			lamport.Update(msg.Lamport)
		}
		cdDispatch(msg, conn)
	}
}

// cdDispatch processa mensagens recebidas pelos regionais quando exercendo papel de comandante.
func cdDispatch(msg shared.Message, conn net.Conn) {
	rID := strings.TrimPrefix(msg.Source, "regional:")

	switch msg.Name {
	case "region_register":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		tcpAddr, _ := payload["tcp_addr"].(string)
		rank := int(toFloat64(payload["rank"]))
		lat := toFloat64(payload["lat"])
		lon := toFloat64(payload["lon"])
		var sectors []string
		if sl, ok := payload["sectors"].([]interface{}); ok {
			for _, s := range sl {
				sectors = append(sectors, fmt.Sprintf("%v", s))
			}
		}
		knownRegionsMu.Lock()
		ri, exists := knownRegions[rID]
		if !exists {
			ri = &RegionSnapshot{
				RegionID: rID,
				Sectors:  make(map[string]*SectorSnapshot),
			}
			knownRegions[rID] = ri
		}
		ri.Status = "online"
		ri.TCPAddr = tcpAddr
		ri.Rank = rank
		ri.Lat = lat
		ri.Lon = lon
		ri.LastSeen = time.Now()
		ri.conn = conn
		ri.enc = json.NewEncoder(conn)
		for _, s := range sectors {
			if _, ok := ri.Sectors[s]; !ok {
				ri.Sectors[s] = &SectorSnapshot{Setor: s, Status: "unknown"}
			}
		}
		knownRegionsMu.Unlock()
		electionMgr.AddPeer("regional:"+rID, rank)
		fmt.Printf("✅ [Commander Duties] Regional %s registrado (lat=%.4f lon=%.4f)\n", rID, lat, lon)
		pushEvent("CD_REGION_REGISTERED", map[string]interface{}{"region": rID})

		// Salva TCPAddr nos peers para comunicação direta durante eleição
		peerRegionsMu.Lock()
		peerRegions[rID] = tcpAddr
		peerRegionsMu.Unlock()

	case "region_recovered":
		// Regional que estava offline voltou
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		tcpAddr, _ := payload["tcp_addr"].(string)
		lat := toFloat64(payload["lat"])
		lon := toFloat64(payload["lon"])
		var claimedSectors []string
		if sl, ok := payload["claimed_sectors"].([]interface{}); ok {
			for _, s := range sl {
				claimedSectors = append(claimedSectors, fmt.Sprintf("%v", s))
			}
		}
		fmt.Printf("🔄 [Commander Duties] Regional %s voltou! Reivindicando %v\n",
			rID, claimedSectors)

		knownRegionsMu.Lock()
		ri, exists := knownRegions[rID]
		if !exists {
			ri = &RegionSnapshot{
				RegionID: rID,
				Sectors:  make(map[string]*SectorSnapshot),
			}
			knownRegions[rID] = ri
		}
		ri.Status = "online"
		ri.TCPAddr = tcpAddr
		ri.Lat = lat
		ri.Lon = lon
		ri.LastSeen = time.Now()
		ri.conn = conn
		ri.enc = json.NewEncoder(conn)
		knownRegionsMu.Unlock()

		// Devolve setores ao regional que voltou
		go cdReturnSectors(rID, tcpAddr, claimedSectors)
		pushEvent("CD_REGION_RECOVERED", map[string]interface{}{
			"region": rID, "claimed": claimedSectors,
		})

	case "region_summary":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		sectorsRaw, _ := payload["sectors"].([]interface{})
		forecastsRaw, _ := payload["forecasts"].([]interface{})

		knownRegionsMu.Lock()
		if ri, ok := knownRegions[rID]; ok {
			ri.LastSeen = time.Now()
			ri.Status = "online"
			for _, sr := range sectorsRaw {
				sm, ok := sr.(map[string]interface{})
				if !ok {
					continue
				}
				setor, _ := sm["setor"].(string)
				umidade := toFloat64(sm["umidade"])
				irrigando, _ := sm["irrigando"].(bool)
				status, _ := sm["status"].(string)
				zonaOrigem, _ := sm["zona_origem"].(string)
				if setor != "" {
					snap := &SectorSnapshot{
						Setor:      setor,
						Umidade:    umidade,
						Irrigando:  irrigando,
						Status:     status,
						UpdatedAt:  time.Now(),
						ZonaOrigem: zonaOrigem,
					}
					// Associa previsão da zona correta
					for _, fr := range forecastsRaw {
						fm, ok := fr.(map[string]interface{})
						if !ok {
							continue
						}
						origemZona, _ := fm["origem_zona"].(string)
						if origemZona == zonaOrigem || (zonaOrigem == "" && origemZona == rID) {
							fc := &shared.WeatherForecast{
								VaiChover:   fm["vai_chover"].(bool),
								Intensidade: fmt.Sprintf("%v", fm["intensidade"]),
								TotalChuva:  toFloat64(fm["total_chuva"]),
								OrigemZona:  origemZona,
							}
							snap.Forecast = fc

							// Atualiza zoneForecasts local para uso no workflowGlobal
							// mesmo que o Redis esteja offline
							forecastsMu.Lock()
							zoneForecasts[origemZona] = &ZoneForecast{
								Lat:       ri.Lat,
								Lon:       ri.Lon,
								ZonaID:    origemZona,
								Forecast:  *fc,
								UpdatedAt: time.Now(),
							}
							forecastsMu.Unlock()
							break
						}
					}
					ri.Sectors[setor] = snap
				}
			}
		}
		knownRegionsMu.Unlock()

	case "heartbeat_regional":
		knownRegionsMu.Lock()
		if ri, ok := knownRegions[rID]; ok {
			ri.LastSeen = time.Now()
			ri.Status = "online"
		}
		knownRegionsMu.Unlock()
		ack := shared.NewMessage(shared.TypeReply, "heartbeat_ack", "regional:"+regionID, nil)
		ack.Lamport = lamport.Tick()
		ack.Vector = vector.Tick()
		json.NewEncoder(conn).Encode(ack)

	case "election", "election_ok", "coordinator":
		cdHandleElectionRelay(msg)

	default:
		fmt.Printf("📥 [Commander Duties] MSG de %s: %s\n", rID, msg.Name)
	}
}

func cdHandleElectionRelay(msg shared.Message) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}
	target, _ := payload["target"].(string)
	if target == "" {
		return
	}
	targetID := strings.TrimPrefix(target, "regional:")
	knownRegionsMu.RLock()
	ri, ok := knownRegions[targetID]
	knownRegionsMu.RUnlock()
	if !ok || ri.enc == nil {
		return
	}
	relay := shared.NewMessage(msg.Type, msg.Name, msg.Source, msg.Payload)
	relay.Lamport = lamport.Tick()
	ri.enc.Encode(relay)
}

// cdDetectRegionalFailure detecta falha de regional quando exercendo papel de comandante.
func cdDetectRegionalFailure(rID string) {
	knownRegionsMu.Lock()
	ri, ok := knownRegions[rID]
	if !ok {
		knownRegionsMu.Unlock()
		return
	}
	ri.Status = "offline"
	var failedSectors []string
	var originLat, originLon float64
	for setor, snap := range ri.Sectors {
		failedSectors = append(failedSectors, setor)
		_ = snap
	}
	originLat = ri.Lat
	originLon = ri.Lon
	knownRegionsMu.Unlock()

	if len(failedSectors) == 0 {
		return
	}

	pushEvent("CD_REGION_OFFLINE", map[string]interface{}{
		"region": rID, "sectors": failedSectors,
	})

	target := cdFindBestRegion(rID)
	if target == "" {
		fmt.Printf("⚠️  [Commander Duties] Nenhum regional disponível para migração!\n")
		return
	}

	knownRegionsMu.RLock()
	targetRI := knownRegions[target]
	targetAddr := ""
	if targetRI != nil {
		targetAddr = targetRI.TCPAddr
	}
	knownRegionsMu.RUnlock()

	fmt.Printf("📦 [Commander Duties] Migrando %d setores de %s → %s\n",
		len(failedSectors), rID, target)

	cmd := shared.NewMessage(shared.TypeCommand, "sector_migrate", "regional:"+regionID,
		shared.SectorMigratePayload{
			Sectors:        failedSectors,
			FromRegion:     rID,
			ToRegion:       target,
			SensorFallback: targetAddr,
			OriginLat:      originLat,
			OriginLon:      originLon,
		})
	cmd.Lamport = lamport.Tick()
	cmd.Vector = vector.Tick()

	knownRegionsMu.RLock()
	tRI := knownRegions[target]
	knownRegionsMu.RUnlock()
	if tRI != nil && tRI.enc != nil {
		tRI.enc.Encode(cmd)
	}
	pushEvent("CD_SECTORS_MIGRATION_ORDERED", map[string]interface{}{
		"from": rID, "to": target, "sectors": failedSectors,
	})
}

// cdReturnSectors devolve setores ao regional que voltou.
func cdReturnSectors(recoveredRegion, recoveredAddr string, claimedSectors []string) {
	// Descobre qual regional está segurando os setores
	holderMap := make(map[string][]string) // holder → setores que segurou

	knownRegionsMu.RLock()
	for holderID, ri := range knownRegions {
		if holderID == recoveredRegion {
			continue
		}
		for _, setor := range claimedSectors {
			if _, exists := ri.Sectors[setor]; exists {
				holderMap[holderID] = append(holderMap[holderID], setor)
			}
		}
	}
	knownRegionsMu.RUnlock()

	for holderID, sectors := range holderMap {
		fmt.Printf("📤 [Commander Duties] Ordenando %s devolver %v ao Regional %s\n",
			holderID, sectors, recoveredRegion)

		cmd := shared.NewMessage(shared.TypeCommand, "sector_return", "regional:"+regionID,
			shared.SectorReturnPayload{
				Sectors:    sectors,
				ToRegion:   recoveredRegion,
				ToTCPAddr:  recoveredAddr,
				FromRegion: holderID,
			})
		cmd.Lamport = lamport.Tick()
		cmd.Vector = vector.Tick()

		knownRegionsMu.RLock()
		ri := knownRegions[holderID]
		knownRegionsMu.RUnlock()
		if ri != nil && ri.enc != nil {
			ri.enc.Encode(cmd)
		}

		// Atualiza state: remove setores do holder, adiciona ao regional recuperado
		knownRegionsMu.Lock()
		for _, setor := range sectors {
			delete(knownRegions[holderID].Sectors, setor)
			if _, ok := knownRegions[recoveredRegion]; ok {
				knownRegions[recoveredRegion].Sectors[setor] = &SectorSnapshot{
					Setor:     setor,
					Status:    "recovering",
					UpdatedAt: time.Now(),
				}
			}
		}
		knownRegionsMu.Unlock()

		pushEvent("CD_SECTORS_RETURN_ORDERED", map[string]interface{}{
			"from": holderID, "to": recoveredRegion, "sectors": sectors,
		})
	}
}

func cdFindBestRegion(excludeID string) string {
	knownRegionsMu.RLock()
	defer knownRegionsMu.RUnlock()

	// Pega coordenadas do regional que caiu
	failedLat, failedLon := 0.0, 0.0
	if failed, ok := knownRegions[excludeID]; ok {
		failedLat = failed.Lat
		failedLon = failed.Lon
	}

	best := ""
	bestDist := math.MaxFloat64
	bestLoad := 999

	for id, ri := range knownRegions {
		if id == excludeID || ri.Status != "online" {
			continue
		}

		dist := haversine(failedLat, failedLon, ri.Lat, ri.Lon)
		load := len(ri.Sectors)

		if dist < bestDist-10 || (math.Abs(dist-bestDist) <= 10 && load < bestLoad) {
			bestDist = dist
			bestLoad = load
			best = id
			fmt.Printf("   📍 Candidato: Regional %s (dist=%.1fkm, setores=%d)\n",
				id, dist, load)
		}
	}

	if best != "" {
		fmt.Printf("   ✅ Melhor candidato: Regional %s (%.1fkm do Regional %s)\n",
			best, bestDist, excludeID)
	}
	return best
}

// haversine calcula distância em km entre dois pontos geográficos.
func haversine(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371.0
	dLat := (lat2 - lat1) * math.Pi / 180
	dLon := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*math.Pi/180)*math.Cos(lat2*math.Pi/180)*
			math.Sin(dLon/2)*math.Sin(dLon/2)
	return R * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}

// startWorkflowGlobal inicia o loop de decisão de irrigação (Commander Duties).
// Usa as previsões enviadas pelos regionais nos resumos.
func startWorkflowGlobal() {
	fmt.Printf("🔄 [Commander Duties] Workflow global iniciado\n")
	time.Sleep(10 * time.Second) // aguarda regionais reconectarem

	// Busca previsões de todas as zonas conhecidas antes do primeiro workflow
	// Garante que não tomamos decisões cegas logo após assumir o comando
	fetchForecastsForKnownRegions()

	workflowGlobal()
	ticker := time.NewTicker(WORKFLOW_INTERVAL)
	defer ticker.Stop()
	for range ticker.C {
		commanderDutiesMu.Lock()
		active := commanderDutiesActive
		commanderDutiesMu.Unlock()
		if !active {
			return
		}
		workflowGlobal()
	}
}

// fetchForecastsForKnownRegions busca previsão meteorológica de todas as zonas
// dos regionais conhecidos. Chamado ao assumir Commander Duties para garantir
// que o workflowGlobal() tem dados climáticos completos desde o início.
func fetchForecastsForKnownRegions() {
	knownRegionsMu.RLock()
	type zonaInfo struct {
		lat, lon float64
		zonaID   string
	}
	var zonas []zonaInfo
	for rID, ri := range knownRegions {
		if ri.Lat != 0 || ri.Lon != 0 {
			zonas = append(zonas, zonaInfo{ri.Lat, ri.Lon, rID})
		}
	}
	knownRegionsMu.RUnlock()

	// Adiciona própria zona se não estiver na lista
	propria := true
	for _, z := range zonas {
		if z.zonaID == regionID {
			propria = false
			break
		}
	}
	if propria {
		zonas = append(zonas, zonaInfo{regionLat, regionLon, regionID})
	}

	if len(zonas) == 0 {
		fmt.Printf("ℹ️  [Commander Duties] Nenhuma zona conhecida para buscar previsão\n")
		return
	}

	fmt.Printf("🌤️  [Commander Duties] Buscando previsões de %d zonas antes do workflow...\n", len(zonas))
	for _, z := range zonas {
		go func(lat, lon float64, zona string) {
			if fc, hit := cache.GetForecast(redisCtx, lat, lon); hit {
				// Já está no cache Redis — atualiza zoneForecasts local
				forecastsMu.Lock()
				zoneForecasts[zona] = &ZoneForecast{
					Lat: lat, Lon: lon, ZonaID: zona,
					Forecast: fc, UpdatedAt: time.Now(),
				}
				forecastsMu.Unlock()
				fmt.Printf("   🎯 Previsão zona %s do cache Redis\n", zona)
				return
			}
			// Cache miss — busca da API
			if _, err := fetchWeather(lat, lon, zona); err != nil {
				fmt.Printf("   ⚠️  Previsão zona %s falhou: %v\n", zona, err)
			}
		}(z.lat, z.lon, z.zonaID)
	}

	// Aguarda um pouco para as goroutines terminarem antes do primeiro workflow
	time.Sleep(3 * time.Second)
}

func workflowGlobal() {
	fmt.Printf("🔄 [Commander Duties] Executando workflow global\n")
	fmt.Printf("─────────────────────────────────────────\n")

	knownRegionsMu.RLock()
	defer knownRegionsMu.RUnlock()

	totalSetores := 0
	for _, ri := range knownRegions {
		if ri.Status == "online" {
			totalSetores += len(ri.Sectors)
		}
	}
	fmt.Printf("📊 Analisando %d setores online\n\n", totalSetores)

	for rID, ri := range knownRegions {
		if ri.Status != "online" {
			continue
		}
		for setor, snap := range ri.Sectors {
			if snap.Status != "online" {
				fmt.Printf("⏭️  [%s] Ignorado — status: %s\n", setor, snap.Status)
				continue
			}
			if time.Since(snap.UpdatedAt) > SUMMARY_WINDOW {
				fmt.Printf("⏭️  [%s] Ignorado — sem leitura recente (última há %s)\n",
					setor, time.Since(snap.UpdatedAt).Round(time.Second))
				continue
			}

			umidade := snap.Umidade
			deficit := UMIDADE_IDEAL - umidade

			fmt.Printf("🌱 [%s] Umidade: %.1f%% | Ideal: %.0f%% | Déficit: %.1f%%\n",
				setor, umidade, UMIDADE_IDEAL, deficit)

			// Umidade já está boa
			if deficit <= 0 {
				fmt.Printf("   ✅ Não irrigar — umidade %.1f%% acima ou igual ao ideal (%.0f%%)\n\n",
					umidade, UMIDADE_IDEAL)
				pushEvent("CD_WORKFLOW_DECISION", map[string]interface{}{
					"setor": setor, "decisao": "nao_irrigar",
					"motivo":   "umidade_adequada",
					"detalhes": fmt.Sprintf("umidade %.1f%% >= %.0f%% ideal", umidade, UMIDADE_IDEAL),
				})
				continue
			}

			// Verifica previsão de chuva
			var forecast *shared.WeatherForecast
			if snap.Forecast != nil {
				forecast = snap.Forecast
			}

			if forecast != nil {
				zona := forecast.OrigemZona
				if forecast.VaiChover && forecast.TotalChuva > 0 {
					chuva := forecast.TotalChuva
					deficitAposChuva := deficit - chuva
					fmt.Printf("   🌧️  Chuva prevista na zona %s: %.1fmm (prob. alta)\n", zona, chuva)

					if deficitAposChuva <= 0 {
						fmt.Printf("   ✅ Não irrigar — chuva prevista (%.1fmm) cobre o déficit (%.1f%%)\n\n",
							chuva, deficit)
						pushEvent("CD_WORKFLOW_DECISION", map[string]interface{}{
							"setor": setor, "decisao": "nao_irrigar",
							"motivo":   "chuva_cobre_deficit",
							"detalhes": fmt.Sprintf("chuva prevista %.1fmm >= déficit %.1f%%", chuva, deficit),
							"zona":     zona,
						})
						if snap.Irrigando {
							stop := shared.NewMessage(shared.TypeCommand, "global_stop_irrigate",
								"regional:"+regionID,
								map[string]interface{}{"setor": setor, "motivo": "chuva_prevista"})
							stop.Lamport = lamport.Tick()
							if ri.enc != nil {
								ri.enc.Encode(stop)
							}
							fmt.Printf("   🛑 Irrigação em andamento interrompida — chuva a caminho\n\n")
						}
						continue
					}

					// Chuva parcial — reduz volume
					deficit = deficitAposChuva
					fmt.Printf("   ⚡ Irrigar parcialmente — chuva (%.1fmm) cobre parte, déficit restante: %.1f%%\n",
						chuva, deficit)
					pushEvent("CD_WORKFLOW_DECISION", map[string]interface{}{
						"setor": setor, "decisao": "irrigar_reduzido",
						"motivo":          "chuva_parcial",
						"detalhes":        fmt.Sprintf("chuva %.1fmm reduz déficit para %.1f%%", chuva, deficit),
						"volume_reduzido": round2(deficit),
						"zona":            zona,
					})
				} else if !forecast.VaiChover {
					fmt.Printf("   ☀️  Sem chuva prevista na zona %s — irrigação necessária\n", zona)
				}
			} else {
				fmt.Printf("   ❓ Sem previsão meteorológica disponível — irrigando pelo déficit\n")
			}

			// Irrigar
			fmt.Printf("   💧 Irrigar %.2fmm (umidade atual %.1f%% → meta %.0f%%)\n\n",
				round2(deficit), umidade, UMIDADE_IDEAL)

			cmd := shared.NewMessage(shared.TypeCommand, "global_irrigate", "regional:"+regionID,
				shared.GlobalIrrigatePayload{
					Setor:  setor,
					Volume: round2(deficit),
					Motivo: "cd_workflow_global",
				})
			cmd.Lamport = lamport.Tick()
			cmd.Vector = vector.Tick()
			if ri.enc != nil {
				if err := ri.enc.Encode(cmd); err != nil {
					fmt.Printf("   ❌ Regional %s: %v\n", rID, err)
				} else {
					pushEvent("CD_WORKFLOW_DECISION", map[string]interface{}{
						"setor": setor, "decisao": "irrigar",
						"motivo":        "deficit_umidade",
						"detalhes":      fmt.Sprintf("umidade %.1f%% abaixo de %.0f%%, irrigando %.2fmm", umidade, UMIDADE_IDEAL, round2(deficit)),
						"volume":        round2(deficit),
						"regional":      rID,
						"umidade_atual": umidade,
					})
				}
			}
		}
	}
	fmt.Printf("─────────────────────────────────────────\n\n")
}

// ============================================================================
// COMUNICAÇÃO TCP COM SENSORES LOCAIS
// ============================================================================

func handleSensorConn(conn net.Conn) {
	defer func() {
		conn.Close()
		addr := conn.RemoteAddr().String()
		sensorsMu.Lock()
		for setor, info := range sensors {
			if info.conn != nil && info.conn.RemoteAddr().String() == addr {
				info.conn = nil
				info.Status = "disconnected"
				fmt.Printf("🔌 [Regional %s] Sensor desconectado: %s\n", regionID, setor)
				pushEvent("SENSOR_DISCONNECTED", map[string]interface{}{"setor": setor})
				break
			}
		}
		sensorsMu.Unlock()
	}()

	dec := json.NewDecoder(bufio.NewReader(conn))
	for {
		var msg shared.Message
		if err := dec.Decode(&msg); err != nil {
			return
		}
		if msg.Lamport > 0 {
			lamport.Update(msg.Lamport)
		}
		if msg.Vector != nil {
			vector.Update(msg.Source, msg.Vector)
		}
		fmt.Printf("📥 [Regional %s] %s de %s | L=%d\n",
			regionID, msg.Name, msg.Source, lamport.Value())
		dispatchSensorMsg(msg, conn)
	}
}

func dispatchSensorMsg(msg shared.Message, conn net.Conn) {
	setor := shared.NormalizeProcID(msg.Source)

	// Mensagens de eleição chegam via TCP direto (sem passar pelo comandante)
	switch msg.Name {
	case "election":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		from, _ := payload["candidate_id"].(string)
		fmt.Printf("📥 [Regional %s] ELECTION direto de %s\n", regionID, from)
		electionMgr.ReceiveElectionMessage(from)
		return
	case "election_ok":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		from, _ := payload["candidate_id"].(string)
		fmt.Printf("📥 [Regional %s] ELECTION_OK direto de %s\n", regionID, from)
		electionMgr.ReceiveOKMessage(from)
		return
	case "coordinator":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		coord, _ := payload["candidate_id"].(string)
		fmt.Printf("📥 [Regional %s] COORDINATOR direto: %s\n", regionID, coord)
		electionMgr.ReceiveCoordinatorMessage(coord)
		return
	}

	switch msg.Name {

	case "sensor_register":
		sensorsMu.Lock()
		if existing, exists := sensors[setor]; exists {
			// Sensor já existe - atualizar conexão (reconexão)
			if existing.conn != nil {
				existing.conn.Close() // Fechar conexão antiga
			}
			existing.conn = conn
			existing.Status = "online"
			sensorsMu.Unlock()
			fmt.Printf("🔄 [Regional %s] Sensor RE-registrado: %s\n", regionID, setor)
			pushEvent("SENSOR_REREGISTERED", map[string]interface{}{"setor": setor, "regional": regionID})
		} else {
			// Novo sensor
			sensors[setor] = &SensorInfo{
				Setor:       setor,
				Status:      "online",
				ConnectedAt: time.Now(),
				conn:        conn,
				ZonaOrigem:  regionID,
			}
			sensorsMu.Unlock()

			// Registra nos setores originais se for novo
			originalSectorsMu.Lock()
			found := false
			for _, s := range originalSectors {
				if s == setor {
					found = true
					break
				}
			}
			if !found {
				originalSectors = append(originalSectors, setor)
			}
			originalSectorsMu.Unlock()

			fmt.Printf("✅ [Regional %s] Sensor registrado: %s\n", regionID, setor)
			pushEvent("SENSOR_REGISTERED", map[string]interface{}{"setor": setor, "regional": regionID})
		}

		heartbeatMgr.Register(setor)
		// registra no Redis para presença distribuída
		redisstore.HeartbeatRegister(redisCtx, "regional:"+regionID, setor)
		electionMgr.AddPeer(setor, 0)
		go func() {
			if err := registerWithCommander(); err != nil {
				fmt.Printf("⚠️  Falha ao atualizar comandante: %v\n", err)
			}
		}()

	case "sensor_reading":
		handleReading(msg, setor, conn) // Passar conn para atualizar se necessário

	case "heartbeat":
		heartbeatMgr.Update(setor)
		//atualiza TTL no Redis
		redisstore.HeartbeatUpdate(redisCtx, "regional:"+regionID, setor, 60*time.Second)

	case "mutex_request":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		ts := toFloat64(payload["timestamp"])
		mutexCoord.ReceiveRequest(setor, int(ts))
		pushEvent("MUTEX_REQUEST", map[string]interface{}{"setor": setor, "ts": int(ts)})

	case "mutex_release":
		mutexCoord.ReceiveRelease(setor)
		pushEvent("MUTEX_RELEASE", map[string]interface{}{"setor": setor})
	}
}

func handleReading(msg shared.Message, setor string, conn net.Conn) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}
	umidade := toFloat64(payload["umidade"])
	aguaNoSolo := toFloat64(payload["agua_no_solo"])
	irrigando, _ := payload["irrigando"].(bool)
	tempoRestante := toFloat64(payload["tempo_restante"])

	r := SensorReading{
		Setor:         setor,
		Umidade:       umidade,
		AguaNoSolo:    aguaNoSolo,
		Irrigando:     irrigando,
		TempoRestante: int64(tempoRestante),
		Timestamp:     time.Now().Format(time.RFC3339),
	}

	sensorsMu.Lock()
	if info, ok := sensors[setor]; ok {
		if info.Status == "offline" || info.Status == "suspect" {
			info.Status = "online"
			fmt.Printf("✅ [Regional %s] Sensor %s recuperado via TCP\n", regionID, setor)
			pushEvent("SENSOR_RECOVERED_TCP", map[string]interface{}{"setor": setor})
		}

		// Atualizar conexão se necessário (caso tenha reconectado)
		if info.conn != conn {
			info.conn = conn
		}

		if info.LastVector != nil && msg.Vector != nil {
			rel := shared.CompareVectors(info.LastVector, msg.Vector)
			switch rel {
			case "before":
				fmt.Printf("⏱️  [%s] Leitura causal: anterior→atual (L=%d→%d)\n",
					setor, info.LastLamport, msg.Lamport)
			case "concurrent":
				fmt.Printf("⚡ [%s] Leituras CONCORRENTES (L=%d vs %d)\n",
					setor, info.LastLamport, msg.Lamport)
				pushEvent("CAUSAL_ANOMALY", map[string]interface{}{
					"setor": setor, "tipo": "leituras_concorrentes",
				})
			}
		}
		info.LastReading = &r
		if msg.Vector != nil {
			info.LastVector = msg.Vector
		}
		info.LastLamport = msg.Lamport
	}
	sensorsMu.Unlock()

	historicoMu.Lock()
	historico[setor] = append(historico[setor], r)
	if len(historico[setor]) > HIST_MAX {
		historico[setor] = historico[setor][len(historico[setor])-HIST_MAX:]
	}
	historicoMu.Unlock()

	redisstore.PushReading(redisCtx, "regional:"+regionID, redisstore.ReadingRecord{
		Setor:         r.Setor,
		Umidade:       r.Umidade,
		AguaNoSolo:    r.AguaNoSolo,
		Irrigando:     r.Irrigando,
		TempoRestante: r.TempoRestante,
		Timestamp:     r.Timestamp,
	})

	pushEvent("SENSOR_READING", map[string]interface{}{
		"setor": setor, "umidade": round2(umidade), "irrigando": irrigando,
	})

	if umidade < UMIDADE_CRITICA_BAIXA {
		pushEvent("ALERT_LOW_HUMIDITY", map[string]interface{}{
			"setor": setor, "umidade": round2(umidade),
		})
		// FASE 6: publica alerta no canal Redis
		redisstore.PublishAlert(redisCtx, "regional:"+regionID, "ALERT_LOW_HUMIDITY",
			map[string]interface{}{"setor": setor, "umidade": round2(umidade)}, lamport.Value())
	} else if umidade > UMIDADE_CRITICA_ALTA {
		pushEvent("ALERT_HIGH_HUMIDITY", map[string]interface{}{
			"setor": setor, "umidade": round2(umidade),
		})
		// FASE 6: publica alerta no canal Redis
		redisstore.PublishAlert(redisCtx, "regional:"+regionID, "ALERT_HIGH_HUMIDITY",
			map[string]interface{}{"setor": setor, "umidade": round2(umidade)}, lamport.Value())
	}
}

// ============================================================================
// UDP HEARTBEAT dos sensores
// ============================================================================

func startUDPServer() {
	addr, err := net.ResolveUDPAddr("udp", ":"+udpPort)
	if err != nil {
		fmt.Printf("❌ UDP: %v\n", err)
		return
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		fmt.Printf("❌ UDP: %v\n", err)
		return
	}
	defer conn.Close()
	fmt.Printf("💓 [Regional %s] UDP heartbeats em :%s\n", regionID, udpPort)
	buf := make([]byte, 256)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		setor := shared.NormalizeProcID(string(buf[:n]))
		if setor != "" {
			heartbeatMgr.Update(setor)
		}
	}
}

// ============================================================================
// API HTTP LOCAL
// ============================================================================

func startHTTPServer() {
	mux := http.NewServeMux()

	cors := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			if r.Method == "OPTIONS" {
				w.WriteHeader(200)
				return
			}
			h(w, r)
		}
	}
	jr := func(w http.ResponseWriter, data interface{}) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(data)
	}

	mux.HandleFunc("/api/sensors", cors(func(w http.ResponseWriter, r *http.Request) {
		sensorsMu.RLock()
		out := make([]map[string]interface{}, 0, len(sensors))
		for setor, info := range sensors {
			entry := map[string]interface{}{
				"setor":        setor,
				"status":       info.Status,
				"connected_at": info.ConnectedAt,
				"regional":     regionID,
				"zona_origem":  info.ZonaOrigem,
			}
			if info.LastReading != nil {
				entry["umidade"] = info.LastReading.Umidade
				entry["irrigando"] = info.LastReading.Irrigando
				entry["agua_no_solo"] = info.LastReading.AguaNoSolo
			}
			out = append(out, entry)
		}
		sensorsMu.RUnlock()
		jr(w, map[string]interface{}{"regional": regionID, "sensors": out})
	}))

	mux.HandleFunc("/api/forecasts", cors(func(w http.ResponseWriter, r *http.Request) {
		jr(w, map[string]interface{}{
			"regional":  regionID,
			"lat":       regionLat,
			"lon":       regionLon,
			"forecasts": getAllForecasts(),
		})
	}))

	mux.HandleFunc("/api/events", cors(func(w http.ResponseWriter, r *http.Request) {
		limitStr := r.URL.Query().Get("limit")
		limit := 50
		if n, err := strconv.Atoi(limitStr); err == nil {
			limit = n
		}
		eventsMu.Lock()
		start := 0
		if len(events) > limit {
			start = len(events) - limit
		}
		data := make([]Event, len(events[start:]))
		copy(data, events[start:])
		eventsMu.Unlock()
		jr(w, map[string]interface{}{"events": data})
	}))

	mux.HandleFunc("/api/mutex", cors(func(w http.ResponseWriter, r *http.Request) {
		jr(w, map[string]interface{}{
			"holder":    mutexCoord.Holder(),
			"queue":     mutexCoord.QueueSnapshot(),
			"queue_len": mutexCoord.QueueLen(),
		})
	}))

	mux.HandleFunc("/api/election", cors(func(w http.ResponseWriter, r *http.Request) {
		commanderDutiesMu.Lock()
		active := commanderDutiesActive
		commanderDutiesMu.Unlock()
		jr(w, map[string]interface{}{
			"coordinator":             electionMgr.GetCoordinator(),
			"state":                   electionMgr.GetState().String(),
			"commander_online":        commanderOnline,
			"commander_duties_active": active,
		})
	}))

	mux.HandleFunc("/api/status", cors(func(w http.ResponseWriter, r *http.Request) {
		sensorsMu.RLock()
		total := len(sensors)
		sensorsMu.RUnlock()
		commanderDutiesMu.Lock()
		active := commanderDutiesActive
		commanderDutiesMu.Unlock()
		originalSectorsMu.RLock()
		orig := make([]string, len(originalSectors))
		copy(orig, originalSectors)
		originalSectorsMu.RUnlock()
		jr(w, map[string]interface{}{
			"regional":                regionID,
			"lat":                     regionLat,
			"lon":                     regionLon,
			"rank":                    regionRank,
			"sensors_total":           total,
			"sensors_online":          heartbeatMgr.GetOnlineCount(),
			"lamport":                 lamport.Value(),
			"vector":                  vector.Get(),
			"commander_online":        commanderOnline,
			"commander_duties_active": active,
			"is_coordinator":          electionMgr.IsCoordinator(),
			"coordinator":             electionMgr.GetCoordinator(),
			"mutex_holder":            mutexCoord.Holder(),
			"original_sectors":        orig,
			"forecasts":               getAllForecasts(),
		})
	}))

	mux.HandleFunc("/api/irrigate", cors(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", 405)
			return
		}
		var body struct {
			Setor  string  `json:"setor"`
			Volume float64 `json:"volume"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "JSON inválido", 400)
			return
		}
		cmd := shared.NewMessage(shared.TypeCommand, "irrigate", "regional:"+regionID,
			shared.IrrigatePayload{Volume: body.Volume, Motivo: "manual_dashboard"})
		cmd.Target = body.Setor
		if err := sendToSensor(body.Setor, cmd); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		pushEvent("IRRIGATION_MANUAL", map[string]interface{}{
			"setor": body.Setor, "volume": body.Volume,
		})
		jr(w, map[string]interface{}{"ok": true})
	}))

	fmt.Printf("🌐 [Regional %s] API em http://0.0.0.0:%s\n", regionID, httpPort)
	log.Fatal(http.ListenAndServe(":"+httpPort, mux))
}

// ============================================================================
// DETECÇÃO DE FALHA DE SENSOR LOCAL
// ============================================================================

func setupHeartbeatCallbacks() {
	heartbeatMgr.SetCallbacks(
		func(setor string) {
			pushEvent("SENSOR_OFFLINE", map[string]interface{}{"setor": setor, "regional": regionID})
			sensorsMu.Lock()
			if info, ok := sensors[setor]; ok {
				info.Status = "offline"
			}
			sensorsMu.Unlock()
			if mutexCoord.Holder() == setor {
				mutexCoord.ReceiveRelease(setor)
			}
		},
		func(setor string) {
			pushEvent("SENSOR_RECOVERED", map[string]interface{}{"setor": setor, "regional": regionID})
			sensorsMu.Lock()
			if info, ok := sensors[setor]; ok {
				info.Status = "online"
			}
			sensorsMu.Unlock()
		},
	)
}

// ============================================================================
// MAIN
// ============================================================================

func main() {
	fmt.Printf("╔════════════════════════════════════════╗\n")
	fmt.Printf("║   Regional %s - Servidor de Zona       ║\n", regionID)
	fmt.Printf("╚════════════════════════════════════════╝\n")
	fmt.Printf("   TCP sensores:  :%s\n", tcpPort)
	fmt.Printf("   UDP heartbeat: :%s\n", udpPort)
	fmt.Printf("   HTTP API:      :%s\n", httpPort)
	fmt.Printf("   Comandante:    %s\n", commanderAddr)
	fmt.Printf("   Rank eleição:  %d\n", regionRank)
	fmt.Printf("   Localização:   lat=%.4f lon=%.4f\n\n", regionLat, regionLon)

	// Rank 0 é reservado para sensores internamente; rank negativo não faz sentido
	if regionRank <= 0 {
		fmt.Printf("❌ RANK inválido (%d). Use RANK=1 ou maior. Ranks iguais entre regionais causam problemas na eleição.\n", regionRank)
		os.Exit(1)
	}

	currentCommanderAddr = commanderAddr

	// ---- inicializa Redis (circuit breaker integrado) -----------
	redisstore.Init(redisCtx)

	// ---- Keyspace Notifications para heartbeat sem polling --------
	redisstore.SubscribeExpiredHeartbeats(redisCtx, func(nodeID, sensorID string) {
		if nodeID != "regional:"+regionID {
			return
		}
		fmt.Printf("⏰ [Heartbeat Redis] %s expirou (TTL)\n", sensorID)
		heartbeatMgr.CheckFailures() // força verificação local também
	})

	// ----  Assina alertas do sistema --------------------------------
	redisstore.SubscribeAlerts(redisCtx, func(msg redisstore.PubSubMessage) {
		fmt.Printf("🚨 [PubSub] Alerta recebido: %s de %s\n", msg.Name, msg.Source)
	})

	// ----  Assina notificações direcionadas a este regional ---------
	redisstore.SubscribeNotifications(redisCtx, regionID, func(msg redisstore.PubSubMessage) {
		fmt.Printf("📨 [PubSub] Notificação: %s\n", msg.Name)
	})

	// ---- Inicializa componentes --------------------------------------------
	resourceID := "irrigation_valve_" + regionID
	grantFn := func(processID, resourceID string) {
		grant := shared.NewMessage(shared.TypeReply, "mutex_grant", "regional:"+regionID,
			map[string]interface{}{"resource_id": resourceID, "granted_to": processID})
		if err := sendToSensor(processID, grant); err != nil {
			fmt.Printf("❌ [Mutex] Falha ao enviar GRANT para %s: %v\n", processID, err)
		} else {
			pushEvent("MUTEX_GRANTED", map[string]interface{}{"setor": processID})
		}
	}

	if redisstore.IsOnline() {
		redisMutex := redisstore.NewRedisMutexCoordinator(redisCtx, resourceID, grantFn)
		mutexCoord = &redisMutexAdapter{redisMutex}
		fmt.Printf("✅ [Mutex] Usando RedisMutexCoordinator (distribuído)\n")
	} else {
		mutexCoord = &localMutexAdapter{shared.NewMutexCoordinator(resourceID, grantFn)}
		fmt.Printf("ℹ️  [Mutex] Usando MutexCoordinator local (Redis offline)\n")
	}

	myID := "regional:" + regionID
	electionMgr = shared.NewElectionManager(myID, regionRank, nil)

	// sendElectionMsg envia mensagem de eleição diretamente ao regional alvo.
	// Quando o comandante está offline, os regionais precisam se comunicar
	// diretamente entre si para o algoritmo Bully funcionar corretamente.
	// Tenta primeiro via conexão existente (knownRegions), senão abre TCP temporário.
	sendElectionMsg := func(msgName, target string) {
		msg := shared.NewMessage(shared.TypeEvent, msgName, myID,
			map[string]interface{}{"candidate_id": myID, "target": target})
		msg.Lamport = lamport.Tick()

		targetID := strings.TrimPrefix(target, "regional:")

		// 1. Tenta via conexão existente no Commander Duties
		knownRegionsMu.RLock()
		ri, exists := knownRegions[targetID]
		knownRegionsMu.RUnlock()
		if exists && ri != nil && ri.enc != nil {
			if err := ri.enc.Encode(msg); err == nil {
				return
			}
		}

		// 2. Busca TCPAddr nos peers conhecidos
		tcpAddr := ""
		if exists && ri != nil && ri.TCPAddr != "" {
			tcpAddr = ri.TCPAddr
		}
		if tcpAddr == "" {
			peerRegionsMu.RLock()
			tcpAddr = peerRegions[targetID]
			peerRegionsMu.RUnlock()
		}

		if tcpAddr == "" {
			fmt.Printf("⚠️  [Eleição] TCPAddr de %s desconhecido — tentando via comandante\n", target)
			sendToCommander(msg)
			return
		}

		// 3. Abre conexão TCP direta temporária
		conn, err := net.DialTimeout("tcp", tcpAddr, 3*time.Second)
		if err != nil {
			fmt.Printf("⚠️  [Eleição] Não conseguiu contatar %s em %s: %v\n", target, tcpAddr, err)
			return
		}
		defer conn.Close()
		json.NewEncoder(conn).Encode(msg)
		fmt.Printf("   📡 [Eleição] %s → %s (direto via %s)\n", msgName, target, tcpAddr)
	}

	electionMgr.SetNetworkCallbacks(
		func(target string) {
			sendElectionMsg("election", target)
		},
		func(target string) {
			sendElectionMsg("election_ok", target)
		},
		func(target string) {
			// Venci a eleição → ativar Commander Duties
			go activateCommanderDuties()

			// Anuncia para todos os regionais conhecidos
			knownRegionsMu.RLock()
			for _, ri := range knownRegions {
				if ri.enc != nil {
					msg := shared.NewMessage(shared.TypeEvent, "coordinator", myID,
						map[string]interface{}{"candidate_id": myID, "target": target})
					msg.Lamport = lamport.Tick()
					ri.enc.Encode(msg)
				}
			}
			knownRegionsMu.RUnlock()

			// Tenta também via comandante (pode ter voltado)
			msg := shared.NewMessage(shared.TypeEvent, "coordinator", myID,
				map[string]interface{}{"candidate_id": myID, "target": target})
			sendToCommander(msg)
		},
	)

	heartbeatMgr = shared.NewHeartbeatMonitor(5*time.Second, 60*time.Second) // timeOut de 60s
	setupHeartbeatCallbacks()
	heartbeatMgr.Start()

	// ---- Inicia previsão meteorológica da própria zona --------------------
	startWeatherLoop()

	// ---- Inicia listeners ANTES de conectar ao comandante -----------------
	// O regional sobe e aceita sensores mesmo se o commander estiver offline.
	ln, err := net.Listen("tcp", ":"+tcpPort)
	if err != nil {
		fmt.Printf("❌ TCP :%s → %v\n", tcpPort, err)
		os.Exit(1)
	}
	defer ln.Close()

	go startUDPServer()
	go startHTTPServer()
	go commanderReceiveLoop()
	go watchCommanderHeartbeat()

	// ---- Conecta ao comandante em background ------------------------------
	// Se o commander não existir ainda (ex: regional reiniciou sozinho),
	// tenta algumas vezes e se não conseguir inicia eleição para assumir.
	go func() {
		fmt.Printf("🔌 Conectando ao comandante %s...\n", commanderAddr)
		maxTentativas := 4 // ~20s tentando antes de iniciar eleição
		tentativas := 0
		for {
			if err := connectToCommander(commanderAddr); err != nil {
				tentativas++
				fmt.Printf("   ⚠️  Comandante indisponível: %v (tentativa %d/%d)\n",
					err, tentativas, maxTentativas)
				if tentativas >= maxTentativas {
					fmt.Printf("🗳️  [Regional %s] Commander não responde após %d tentativas → iniciando eleição\n",
						regionID, tentativas)
					go electionMgr.StartElection()
					return
				}
				time.Sleep(5 * time.Second)
				continue
			}
			break
		}
		if err := registerWithCommander(); err != nil {
			fmt.Printf("⚠️  Falha ao registrar com comandante: %v\n", err)
		}
	}()

	go func() {
		ticker := time.NewTicker(SUMMARY_INTERVAL)
		defer ticker.Stop()
		for range ticker.C {
			sendSummary()
		}
	}()

	ip := getLocalIP()
	fmt.Printf("\n🚀 Regional %s pronto!\n", regionID)
	fmt.Printf("   📡 TCP sensores:      %s:%s\n", ip, tcpPort)
	fmt.Printf("   💓 UDP heartbeats:    %s:%s\n", ip, udpPort)
	fmt.Printf("   🌐 HTTP API:          http://%s:%s\n", ip, httpPort)
	fmt.Printf("   🌤️  Previsão:          lat=%.4f lon=%.4f\n", regionLat, regionLon)
	fmt.Println("\n   Configure sensores com:")
	fmt.Printf("   SERVERS=%s:%s go run sensor.go Setor_1\n\n", ip, tcpPort)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Printf("\n🛑 Regional %s encerrando...\n", regionID)
		ln.Close()
		os.Exit(0)
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		fmt.Printf("🔌 [Regional %s] Nova conexão: %s\n", regionID, conn.RemoteAddr())
		go handleSensorConn(conn)
	}
}

func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "localhost"
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "localhost"
}

func init() {
	vector = shared.NewVectorClock("regional:" + regionID)
}

var _ = strings.Split
