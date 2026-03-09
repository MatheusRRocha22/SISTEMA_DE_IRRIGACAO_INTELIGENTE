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

	"irrigacao-distribuido/redisstore"
	"irrigacao-distribuido/shared"
)

// redisCtx é o contexto global para operações Redis no comandante.
var redisCtx = context.Background()

// ============================================================================
// SERVIDOR COMANDANTE - Coordenador Global
// ============================================================================
// Responsabilidades:
//   1. Receber registros de regionais (nomeação)
//   2. Receber resumos periódicos com previsões meteorológicas de cada zona
//   3. Tomar decisões globais de irrigação usando as previsões de cada zona
//   4. Encaminhar ordens de irrigação ao regional responsável
//   5. Detectar falha de regional → redistribuir setores (passando lat/lon)
//   6. Quando regional volta → devolver setores (sector_return)
//   7. Fazer relay de mensagens de eleição entre regionais
//   8. Se cair → regionais detectam, elegem coordenador temporário
//      Quando volta → inicia eleição e vence (rank 999), coordenador cede
//
// Variáveis de ambiente:
//   TCP_PORT=5000
//   HTTP_PORT=8080
// ============================================================================

var (
	tcpPort  = getEnv("TCP_PORT", "5000")
	httpPort = getEnv("HTTP_PORT", "8080")
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

const (
	COMMANDER_RANK    = 999
	EVENTS_MAX        = 500
	SUMMARY_WINDOW    = 60 * time.Second
	WORKFLOW_INTERVAL = 30 * time.Second
)

// ---- Tipos -----------------------------------------------------------------

type RegionInfo struct {
	RegionID string                     `json:"region_id"`
	TCPAddr  string                     `json:"tcp_addr"`
	Rank     int                        `json:"rank"`
	Status   string                     `json:"status"` // "online", "offline"
	LastSeen time.Time                  `json:"last_seen"`
	Sectors  map[string]*SectorSnapshot `json:"sectors"`
	Lat      float64                    `json:"lat"`
	Lon      float64                    `json:"lon"`
	conn     net.Conn
	enc      *json.Encoder
}

type SectorSnapshot struct {
	Setor      string    `json:"setor"`
	Umidade    float64   `json:"umidade"`
	Irrigando  bool      `json:"irrigando"`
	Status     string    `json:"status"`
	UpdatedAt  time.Time `json:"updated_at"`
	ZonaOrigem string    `json:"zona_origem"`
	// Previsão da zona correta para este setor
	Forecast *shared.WeatherForecast `json:"forecast,omitempty"`
}

type Event struct {
	ID      int64                  `json:"id"`
	Time    time.Time              `json:"time"`
	Type    string                 `json:"type"`
	Details map[string]interface{} `json:"details"`
}

// ---- Estado Global ---------------------------------------------------------

var (
	regionsMu sync.RWMutex
	regions   = make(map[string]*RegionInfo)

	sectorMapMu sync.RWMutex
	sectorMap   = make(map[string]string) // setor → regionID atual

	// Setores originais por regional (para devolução ao voltar)
	// key = regionID, value = lista de setores originais
	originalSectorsMu sync.RWMutex
	originalSectors   = make(map[string][]string)

	eventsMu sync.Mutex
	events   []Event
	eventSeq int64

	lamport = shared.NewLamportClock()
	vector  = shared.NewVectorClock("commander")

	electionMgr *shared.ElectionManager
)

// ============================================================================
// UTILITÁRIOS
// ============================================================================

func round2(x float64) float64 {
	return float64(int64(x*100+0.5)) / 100
}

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
	fmt.Printf("📋 [Commander] EVENT [%s]%s\n", evType, detail)

	// FASE 2: persiste no Redis
	redisstore.PushEvent(redisCtx, "commander", evType, details)
	// FASE 6: publica no stream de eventos para dashboard
	redisstore.PublishEventStream(redisCtx, "commander", evType, details)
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

func sendToRegion(regionID string, msg *shared.Message) error {
	regionsMu.RLock()
	info, ok := regions[regionID]
	regionsMu.RUnlock()
	if !ok || info.enc == nil {
		return fmt.Errorf("regional %s não disponível", regionID)
	}
	msg.Lamport = lamport.Tick()
	msg.Vector = vector.Tick()
	return info.enc.Encode(msg)
}

func getRegionForSector(setor string) string {
	sectorMapMu.RLock()
	defer sectorMapMu.RUnlock()
	return sectorMap[setor]
}

// ============================================================================
// WORKFLOW GLOBAL DE IRRIGAÇÃO
// ============================================================================
// Usa as previsões meteorológicas enviadas pelos regionais nos resumos.
// Cada setor tem associada a previsão da sua zona geográfica de origem,
// permitindo decisões corretas mesmo para setores migrados.

func workflowGlobal() {
	fmt.Printf("🔄 [Commander] Executando workflow global\n")
	fmt.Printf("─────────────────────────────────────────\n")

	regionsMu.RLock()
	defer regionsMu.RUnlock()

	totalSetores := 0
	for _, region := range regions {
		if region.Status != "online" {
			continue
		}
		for _, snap := range region.Sectors {
			if snap.Status == "online" {
				totalSetores++
			}
		}
	}
	fmt.Printf("📊 Analisando %d setores online\n\n", totalSetores)

	for _, region := range regions {
		if region.Status != "online" {
			continue
		}
		for setor, snap := range region.Sectors {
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
			deficit := 45.0 - umidade

			fmt.Printf("🌱 [%s] Umidade: %.1f%% | Ideal: 45%% | Déficit: %.1f%%\n",
				setor, umidade, deficit)

			// Umidade já está boa
			if deficit <= 0 {
				fmt.Printf("   ✅ Não irrigar — umidade %.1f%% acima ou igual ao ideal (45%%)\n\n", umidade)
				pushEvent("WORKFLOW_DECISION", map[string]interface{}{
					"setor": setor, "decisao": "nao_irrigar",
					"motivo":   "umidade_adequada",
					"detalhes": fmt.Sprintf("umidade %.1f%% >= 45%% ideal", umidade),
				})
				continue
			}

			// Verifica previsão de chuva
			if snap.Forecast != nil {
				zona := snap.Forecast.OrigemZona
				if snap.Forecast.VaiChover && snap.Forecast.TotalChuva > 0 {
					chuva := snap.Forecast.TotalChuva
					deficitAposChuva := deficit - chuva
					fmt.Printf("   🌧️  Chuva prevista na zona %s: %.1fmm (prob. alta)\n", zona, chuva)

					if deficitAposChuva <= 0 {
						fmt.Printf("   ✅ Não irrigar — chuva prevista (%.1fmm) cobre o déficit (%.1f%%)\n\n",
							chuva, deficit)
						pushEvent("WORKFLOW_DECISION", map[string]interface{}{
							"setor": setor, "decisao": "nao_irrigar",
							"motivo":   "chuva_cobre_deficit",
							"detalhes": fmt.Sprintf("chuva prevista %.1fmm >= déficit %.1f%%", chuva, deficit),
							"zona":     zona,
						})
						if snap.Irrigando {
							stop := shared.NewMessage(shared.TypeCommand, "global_stop_irrigate",
								"commander",
								map[string]interface{}{"setor": setor, "motivo": "chuva_prevista"})
							sendToRegion(region.RegionID, stop)
							fmt.Printf("   🛑 Irrigação em andamento interrompida — chuva a caminho\n\n")
						}
						continue
					}

					// Chuva parcial — reduz volume
					deficit = deficitAposChuva
					fmt.Printf("   ⚡ Irrigar parcialmente — chuva (%.1fmm) cobre parte, déficit restante: %.1f%%\n",
						chuva, deficit)
					pushEvent("WORKFLOW_DECISION", map[string]interface{}{
						"setor": setor, "decisao": "irrigar_reduzido",
						"motivo":          "chuva_parcial",
						"detalhes":        fmt.Sprintf("chuva %.1fmm reduz déficit para %.1f%%", chuva, deficit),
						"volume_reduzido": round2(deficit),
						"zona":            zona,
					})
				} else if !snap.Forecast.VaiChover {
					fmt.Printf("   ☀️  Sem chuva prevista na zona %s — irrigação necessária\n", zona)
				}
			} else {
				fmt.Printf("   ❓ Sem previsão meteorológica disponível — irrigando pelo déficit\n")
			}

			// Irrigar
			fmt.Printf("   💧 Irrigar %.2fmm (umidade atual %.1f%% → meta 45%%)\n\n",
				round2(deficit), umidade)

			cmd := shared.NewMessage(shared.TypeCommand, "global_irrigate", "commander",
				shared.GlobalIrrigatePayload{
					Setor:  setor,
					Volume: round2(deficit),
					Motivo: "workflow_global",
				})
			if err := sendToRegion(region.RegionID, cmd); err != nil {
				fmt.Printf("   ❌ Regional %s: %v\n", region.RegionID, err)
				continue
			}
			pushEvent("WORKFLOW_DECISION", map[string]interface{}{
				"setor": setor, "decisao": "irrigar",
				"motivo":        "deficit_umidade",
				"detalhes":      fmt.Sprintf("umidade %.1f%% abaixo de 45%%, irrigando %.2fmm", umidade, round2(deficit)),
				"volume":        round2(deficit),
				"regional":      region.RegionID,
				"umidade_atual": umidade,
			})
		}
	}
	fmt.Printf("─────────────────────────────────────────\n\n")
}

func startWorkflow() {
	go func() {
		time.Sleep(20 * time.Second)
		workflowGlobal()
		ticker := time.NewTicker(WORKFLOW_INTERVAL)
		defer ticker.Stop()
		for range ticker.C {
			workflowGlobal()
		}
	}()
}

// ============================================================================
// DETECÇÃO DE FALHA DE REGIONAL E MIGRAÇÃO DE SETORES
// ============================================================================

func detectRegionalFailure(regionID string) {
	regionsMu.Lock()
	info, ok := regions[regionID]
	if !ok {
		regionsMu.Unlock()
		return
	}
	info.Status = "offline"
	info.conn = nil
	info.enc = nil

	var failedSectors []string
	for setor := range info.Sectors {
		failedSectors = append(failedSectors, setor)
	}
	originLat := info.Lat
	originLon := info.Lon
	regionsMu.Unlock()

	if len(failedSectors) == 0 {
		return
	}

	pushEvent("REGION_OFFLINE", map[string]interface{}{
		"region": regionID, "sectors": failedSectors,
		"lat": originLat, "lon": originLon,
	})

	targetRegion := findBestRegionForMigration(regionID)
	if targetRegion == "" {
		fmt.Printf("⚠️  [Commander] Nenhum regional disponível para migração!\n")
		return
	}

	fmt.Printf("📦 [Commander] Migrando %d setores de %s → %s (lat=%.4f lon=%.4f)\n",
		len(failedSectors), regionID, targetRegion, originLat, originLon)

	sectorMapMu.Lock()
	for _, setor := range failedSectors {
		sectorMap[setor] = targetRegion
	}
	sectorMapMu.Unlock()

	// FASE 3: atualiza sectormap no Redis
	redisstore.UpdateSectorMap(redisCtx, func() map[string]string {
		m := make(map[string]string, len(failedSectors))
		for _, s := range failedSectors {
			m[s] = targetRegion
		}
		return m
	}())
	redisstore.UpdateRegionStatus(redisCtx, regionID, "offline")

	regionsMu.RLock()
	targetInfo := regions[targetRegion]
	targetAddr := ""
	if targetInfo != nil {
		targetAddr = targetInfo.TCPAddr
	}
	regionsMu.RUnlock()

	// Inclui lat/lon da zona que caiu para o regional destino
	// consultar a previsão meteorológica correta daquela área
	cmd := shared.NewMessage(shared.TypeCommand, "sector_migrate", "commander",
		shared.SectorMigratePayload{
			Sectors:        failedSectors,
			FromRegion:     regionID,
			ToRegion:       targetRegion,
			SensorFallback: targetAddr,
			OriginLat:      originLat,
			OriginLon:      originLon,
		})
	if err := sendToRegion(targetRegion, cmd); err != nil {
		fmt.Printf("   ❌ Falha ao enviar migração: %v\n", err)
	} else {
		pushEvent("SECTORS_MIGRATION_ORDERED", map[string]interface{}{
			"from": regionID, "to": targetRegion, "sectors": failedSectors,
			"origin_lat": originLat, "origin_lon": originLon,
		})
	}
}

// handleRegionRecovered processa retorno de regional que esteve offline.
// Devolve os setores que foram migrados de volta ao regional recuperado.
func handleRegionRecovered(regionID, tcpAddr string, lat, lon float64, claimedSectors []string, conn net.Conn) {
	fmt.Printf("🔄 [Commander] Regional %s voltou! Reivindicando %v\n", regionID, claimedSectors)

	// Atualiza info do regional
	regionsMu.Lock()
	info, exists := regions[regionID]
	if !exists {
		info = &RegionInfo{
			RegionID: regionID,
			Sectors:  make(map[string]*SectorSnapshot),
		}
		regions[regionID] = info
	}
	info.Status = "online"
	info.TCPAddr = tcpAddr
	info.Lat = lat
	info.Lon = lon
	info.LastSeen = time.Now()
	info.conn = conn
	info.enc = json.NewEncoder(conn)
	regionsMu.Unlock()

	// Descobre quem está segurando os setores do regional recuperado
	holderMap := make(map[string][]string) // holderID → setores que segurou
	for _, setor := range claimedSectors {
		sectorMapMu.RLock()
		holder := sectorMap[setor]
		sectorMapMu.RUnlock()
		if holder != "" && holder != regionID {
			holderMap[holder] = append(holderMap[holder], setor)
		}
	}

	if len(holderMap) == 0 {
		fmt.Printf("   ℹ️  Nenhum setor para devolver ao Regional %s\n", regionID)
		pushEvent("REGION_RECOVERED_NO_RETURN", map[string]interface{}{"region": regionID})
		return
	}

	for holderID, sectors := range holderMap {
		fmt.Printf("📤 [Commander] Ordenando Regional %s devolver %v ao Regional %s\n",
			holderID, sectors, regionID)

		cmd := shared.NewMessage(shared.TypeCommand, "sector_return", "commander",
			shared.SectorReturnPayload{
				Sectors:    sectors,
				ToRegion:   regionID,
				ToTCPAddr:  tcpAddr,
				FromRegion: holderID,
			})
		if err := sendToRegion(holderID, cmd); err != nil {
			fmt.Printf("   ❌ Falha ao ordenar devolução: %v\n", err)
			continue
		}

		// Atualiza mapa de setores
		sectorMapMu.Lock()
		for _, setor := range sectors {
			sectorMap[setor] = regionID
		}
		sectorMapMu.Unlock()

		// Move setores no estado do comandante
		regionsMu.Lock()
		if holderInfo, ok := regions[holderID]; ok {
			for _, setor := range sectors {
				if snap, ok := holderInfo.Sectors[setor]; ok {
					// Transfere para o regional recuperado
					if recoveredInfo, ok := regions[regionID]; ok {
						recoveredInfo.Sectors[setor] = snap
					}
					delete(holderInfo.Sectors, setor)
				}
			}
		}
		regionsMu.Unlock()

		pushEvent("SECTORS_RETURN_ORDERED", map[string]interface{}{
			"from": holderID, "to": regionID, "sectors": sectors,
		})
	}
	pushEvent("REGION_RECOVERED", map[string]interface{}{
		"region": regionID, "lat": lat, "lon": lon,
	})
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

// findBestRegionForMigration encontra o regional online mais próximo
// geograficamente do regional que caiu. Usa carga como desempate.
func findBestRegionForMigration(excludeID string) string {
	regionsMu.RLock()
	defer regionsMu.RUnlock()

	// Pega coordenadas do regional que caiu
	failedLat, failedLon := 0.0, 0.0
	if failed, ok := regions[excludeID]; ok {
		failedLat = failed.Lat
		failedLon = failed.Lon
	}

	best := ""
	bestDist := math.MaxFloat64
	bestLoad := 999

	for id, info := range regions {
		if id == excludeID || info.Status != "online" {
			continue
		}

		dist := haversine(failedLat, failedLon, info.Lat, info.Lon)
		load := len(info.Sectors)

		// Prefere menor distância; em caso de empate (~10km), prefere menor carga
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

// ============================================================================
// COMUNICAÇÃO TCP COM REGIONAIS
// ============================================================================

func handleRegionConn(conn net.Conn) {
	defer func() {
		conn.Close()
		addr := conn.RemoteAddr().String()
		regionsMu.RLock()
		var failedID string
		for id, info := range regions {
			if info.conn != nil && info.conn.RemoteAddr().String() == addr {
				failedID = id
				break
			}
		}
		regionsMu.RUnlock()
		if failedID != "" {
			fmt.Printf("❌ [Commander] Regional %s desconectou\n", failedID)
			go detectRegionalFailure(failedID)
		}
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
		fmt.Printf("📥 [Commander] %s de %s | L=%d\n",
			msg.Name, msg.Source, lamport.Value())
		dispatchRegionMsg(msg, conn)
	}
}

func dispatchRegionMsg(msg shared.Message, conn net.Conn) {
	rID := strings.TrimPrefix(msg.Source, "regional:")

	switch msg.Name {

	case "region_register":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		rID2, _ := payload["region_id"].(string)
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

		regionsMu.Lock()
		info, exists := regions[rID2]
		if !exists {
			info = &RegionInfo{
				RegionID: rID2,
				Sectors:  make(map[string]*SectorSnapshot),
			}
			regions[rID2] = info
		}
		info.Status = "online"
		info.TCPAddr = tcpAddr
		info.Rank = rank
		info.Lat = lat
		info.Lon = lon
		info.LastSeen = time.Now()
		info.conn = conn
		info.enc = json.NewEncoder(conn)
		for _, s := range sectors {
			if _, ok := info.Sectors[s]; !ok {
				info.Sectors[s] = &SectorSnapshot{Setor: s, Status: "unknown"}
			}
		}
		regionsMu.Unlock()

		sectorMapMu.Lock()
		for _, s := range sectors {
			sectorMap[s] = rID2
		}
		sectorMapMu.Unlock()

		// Salva setores originais (usados na devolução ao voltar)
		originalSectorsMu.Lock()
		if _, exists := originalSectors[rID2]; !exists {
			originalSectors[rID2] = make([]string, len(sectors))
			copy(originalSectors[rID2], sectors)
		}
		originalSectorsMu.Unlock()

		electionMgr.AddPeer("regional:"+rID2, rank)
		fmt.Printf("✅ [Commander] Regional %s registrado (rank=%d lat=%.4f lon=%.4f setores=%v)\n",
			rID2, rank, lat, lon, sectors)
		pushEvent("REGION_REGISTERED", map[string]interface{}{
			"region": rID2, "rank": rank, "lat": lat, "lon": lon, "sectors": sectors,
		})

		// Notifica TODOS os regionais sobre os peers conhecidos
		// para que possam se comunicar diretamente durante eleição
		go func(newRegionID, newTCPAddr string) {
			regionsMu.RLock()
			defer regionsMu.RUnlock()
			for id, ri := range regions {
				if ri.enc == nil {
					continue
				}
				// Informa o novo regional sobre todos os já existentes
				if id != newRegionID {
					notify := shared.NewMessage(shared.TypeEvent, "peer_info",
						"commander", map[string]interface{}{
							"region_id": id,
							"tcp_addr":  ri.TCPAddr,
							"rank":      ri.Rank,
						})
					regions[newRegionID].enc.Encode(notify)
					// Informa os já existentes sobre o novo
					peerMsg := shared.NewMessage(shared.TypeEvent, "peer_info",
						"commander", map[string]interface{}{
							"region_id": newRegionID,
							"tcp_addr":  newTCPAddr,
							"rank":      rank,
						})
					ri.enc.Encode(peerMsg)
				}
			}
		}(rID2, tcpAddr)

		// FASE 3: persiste estado no Redis
		redisstore.SaveRegion(redisCtx, redisstore.RegionState{
			RegionID: rID2, TCPAddr: tcpAddr, Rank: rank,
			Status: "online", Lat: lat, Lon: lon,
			LastSeen: time.Now(), Sectors: sectors,
		})
		redisstore.UpdateSectorMap(redisCtx, func() map[string]string {
			m := make(map[string]string, len(sectors))
			for _, s := range sectors {
				m[s] = rID2
			}
			return m
		}())
		redisstore.SaveOriginalSectors(redisCtx, rID2, sectors)

	case "region_recovered":
		// Regional que esteve offline voltou e quer seus setores de volta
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
		go handleRegionRecovered(rID, tcpAddr, lat, lon, claimedSectors, conn)

	case "region_summary":
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return
		}
		sectorsRaw, _ := payload["sectors"].([]interface{})
		forecastsRaw, _ := payload["forecasts"].([]interface{})

		// Constrói mapa de previsões por zona
		forecastByZone := make(map[string]*shared.WeatherForecast)
		for _, fr := range forecastsRaw {
			fm, ok := fr.(map[string]interface{})
			if !ok {
				continue
			}
			origemZona, _ := fm["origem_zona"].(string)
			vaiChover, _ := fm["vai_chover"].(bool)
			intens := fmt.Sprintf("%v", fm["intensidade"])
			totalChuva := toFloat64(fm["total_chuva"])
			lat := toFloat64(fm["lat"])
			lon := toFloat64(fm["lon"])
			forecastByZone[origemZona] = &shared.WeatherForecast{
				Lat:         lat,
				Lon:         lon,
				VaiChover:   vaiChover,
				Intensidade: intens,
				TotalChuva:  totalChuva,
				OrigemZona:  origemZona,
			}
		}

		regionsMu.Lock()
		if info, ok := regions[rID]; ok {
			info.LastSeen = time.Now()
			info.Status = "online"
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
				if setor == "" {
					continue
				}
				snap := &SectorSnapshot{
					Setor:      setor,
					Umidade:    umidade,
					Irrigando:  irrigando,
					Status:     status,
					UpdatedAt:  time.Now(),
					ZonaOrigem: zonaOrigem,
				}
				// Associa a previsão da zona correta
				// Se zona_origem está preenchida, usa a previsão dessa zona
				// Caso contrário, usa a previsão da região atual
				zkey := zonaOrigem
				if zkey == "" {
					zkey = rID
				}
				if fc, ok := forecastByZone[zkey]; ok {
					snap.Forecast = fc
				} else if fc, ok := forecastByZone[rID]; ok {
					// Fallback para previsão da zona atual
					snap.Forecast = fc
				}
				info.Sectors[setor] = snap
				sectorMapMu.Lock()
				sectorMap[setor] = rID
				sectorMapMu.Unlock()
			}
		}
		regionsMu.Unlock()

	case "heartbeat_regional":
		regionsMu.Lock()
		if info, ok := regions[rID]; ok {
			info.LastSeen = time.Now()
			info.Status = "online"
		}
		regionsMu.Unlock()
		ack := shared.NewMessage(shared.TypeReply, "heartbeat_ack", "commander", nil)
		sendToRegion(rID, ack)

	case "election":
		handleElectionRelay(msg)
	case "election_ok":
		handleElectionRelay(msg)
	case "coordinator":
		handleElectionRelay(msg)
		if payload, ok := msg.Payload.(map[string]interface{}); ok {
			if coord, ok := payload["candidate_id"].(string); ok {
				electionMgr.ReceiveCoordinatorMessage(coord)
				pushEvent("NEW_COORDINATOR", map[string]interface{}{"coordinator": coord})
			}
		}

	default:
		fmt.Printf("   ⚠️  [Commander] Mensagem desconhecida: %s\n", msg.Name)
	}
}

func handleElectionRelay(msg shared.Message) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}
	target, _ := payload["target"].(string)
	if target == "" {
		return
	}
	targetID := strings.TrimPrefix(target, "regional:")
	relay := shared.NewMessage(msg.Type, msg.Name, msg.Source, msg.Payload)
	if err := sendToRegion(targetID, relay); err != nil {
		fmt.Printf("   ⚠️  [Election] Relay para %s falhou: %v\n", targetID, err)
	}
}

// ============================================================================
// API HTTP CENTRAL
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

	mux.HandleFunc("/api/regions", cors(func(w http.ResponseWriter, r *http.Request) {
		regionsMu.RLock()
		out := make([]map[string]interface{}, 0, len(regions))
		for _, info := range regions {
			sectors := make([]map[string]interface{}, 0, len(info.Sectors))
			for _, s := range info.Sectors {
				sMap := map[string]interface{}{
					"setor":       s.Setor,
					"umidade":     s.Umidade,
					"irrigando":   s.Irrigando,
					"status":      s.Status,
					"updated_at":  s.UpdatedAt,
					"zona_origem": s.ZonaOrigem,
				}
				if s.Forecast != nil {
					sMap["forecast"] = map[string]interface{}{
						"vai_chover":  s.Forecast.VaiChover,
						"intensidade": s.Forecast.Intensidade,
						"total_chuva": s.Forecast.TotalChuva,
						"origem_zona": s.Forecast.OrigemZona,
					}
				}
				sectors = append(sectors, sMap)
			}
			out = append(out, map[string]interface{}{
				"region_id":    info.RegionID,
				"status":       info.Status,
				"rank":         info.Rank,
				"tcp_addr":     info.TCPAddr,
				"last_seen":    info.LastSeen,
				"lat":          info.Lat,
				"lon":          info.Lon,
				"sectors":      sectors,
				"sector_count": len(info.Sectors),
			})
		}
		regionsMu.RUnlock()
		jr(w, map[string]interface{}{"regions": out, "count": len(out)})
	}))

	mux.HandleFunc("/api/events", cors(func(w http.ResponseWriter, r *http.Request) {
		limit := 50
		if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
			limit = n
		}

		// FASE 2: tenta Redis primeiro
		if redisRecords := redisstore.GetEvents(redisCtx, "commander", limit); len(redisRecords) > 0 {
			jr(w, map[string]interface{}{"events": redisRecords, "count": len(redisRecords), "source": "redis"})
			return
		}

		// Fallback: in-memory
		eventsMu.Lock()
		start := 0
		if len(events) > limit {
			start = len(events) - limit
		}
		data := make([]Event, len(events[start:]))
		copy(data, events[start:])
		eventsMu.Unlock()
		jr(w, map[string]interface{}{"events": data, "count": len(data), "source": "memory"})
	}))

	mux.HandleFunc("/api/election", cors(func(w http.ResponseWriter, r *http.Request) {
		jr(w, map[string]interface{}{
			"coordinator": electionMgr.GetCoordinator(),
			"state":       electionMgr.GetState().String(),
		})
	}))

	mux.HandleFunc("/api/irrigate", cors(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", 405)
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
		regionID := getRegionForSector(body.Setor)
		if regionID == "" {
			http.Error(w, "setor não encontrado", 404)
			return
		}
		cmd := shared.NewMessage(shared.TypeCommand, "global_irrigate", "commander",
			shared.GlobalIrrigatePayload{
				Setor: body.Setor, Volume: body.Volume, Motivo: "manual_dashboard",
			})
		if err := sendToRegion(regionID, cmd); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		pushEvent("IRRIGATION_MANUAL", map[string]interface{}{
			"setor": body.Setor, "volume": body.Volume, "regional": regionID,
		})
		jr(w, map[string]interface{}{"ok": true, "regional": regionID})
	}))

	mux.HandleFunc("/api/simulate/rain", cors(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", 405)
			return
		}
		var body struct {
			MM float64 `json:"mm"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		if body.MM == 0 {
			body.MM = 5.0
		}
		regionsMu.RLock()
		for rID, info := range regions {
			if info.Status != "online" {
				continue
			}
			for setor := range info.Sectors {
				rainCmd := shared.NewMessage(shared.TypeCommand, "global_irrigate", "commander",
					map[string]interface{}{"setor": setor, "mm": body.MM, "type": "rain"})
				sendToRegion(rID, rainCmd)
			}
		}
		regionsMu.RUnlock()
		pushEvent("RAIN_SIMULATED", map[string]interface{}{"mm": body.MM})
		jr(w, map[string]interface{}{"ok": true, "mm": body.MM})
	}))

	mux.HandleFunc("/api/status", cors(func(w http.ResponseWriter, r *http.Request) {
		regionsMu.RLock()
		totalRegions := len(regions)
		onlineRegions := 0
		totalSectors := 0
		for _, info := range regions {
			if info.Status == "online" {
				onlineRegions++
			}
			totalSectors += len(info.Sectors)
		}
		regionsMu.RUnlock()
		jr(w, map[string]interface{}{
			"role":           "commander",
			"regions_total":  totalRegions,
			"regions_online": onlineRegions,
			"sectors_total":  totalSectors,
			"lamport":        lamport.Value(),
			"vector":         vector.Get(),
			"coordinator":    electionMgr.GetCoordinator(),
			"timestamp":      time.Now().Format(time.RFC3339),
		})
	}))

	mux.HandleFunc("/api/redis/status", cors(func(w http.ResponseWriter, r *http.Request) {
		jr(w, map[string]interface{}{
			"online":  redisstore.IsOnline(),
			"addr":    getEnv("REDIS_ADDR", "localhost:6379"),
			"disable": getEnv("REDIS_DISABLE", "false"),
		})
	}))

	fmt.Printf("🌐 [Commander] HTTP API em http://0.0.0.0:%s\n", httpPort)
	fmt.Println("   GET  /api/regions       → todos os regionais, setores e previsões")
	fmt.Println("   GET  /api/events        → log de eventos")
	fmt.Println("   GET  /api/election      → estado da eleição")
	fmt.Println("   POST /api/irrigate      → irrigação manual")
	fmt.Println("   POST /api/simulate/rain → simula chuva")
	fmt.Println("   GET  /api/status        → health check")
	log.Fatal(http.ListenAndServe(":"+httpPort, mux))
}

// ============================================================================
// MAIN
// ============================================================================

func main() {
	fmt.Println("╔════════════════════════════════════════╗")
	fmt.Println("║   COMANDANTE - Coordenador Global      ║")
	fmt.Println("║   Sistema de Irrigação Inteligente     ║")
	fmt.Println("╚════════════════════════════════════════╝")
	fmt.Printf("   TCP regionais: :%s\n", tcpPort)
	fmt.Printf("   HTTP API:      :%s\n\n", httpPort)

	// ---- FASE 1-6: Inicializa Redis ----------------------------------------
	redisOnline := redisstore.Init(redisCtx)

	// ---- FASE 3: Restaura estado do Redis após reinicialização --------------
	if redisOnline {
		fmt.Println("♻️  [Commander] Restaurando estado do Redis...")

		// Restaura regiões
		storedRegions, err := redisstore.LoadAllRegions(redisCtx)
		if err == nil && len(storedRegions) > 0 {
			regionsMu.Lock()
			for _, r := range storedRegions {
				regions[r.RegionID] = &RegionInfo{
					RegionID: r.RegionID,
					TCPAddr:  r.TCPAddr,
					Rank:     r.Rank,
					Status:   "offline", // assume offline até reconectar
					LastSeen: r.LastSeen,
					Lat:      r.Lat,
					Lon:      r.Lon,
					Sectors:  make(map[string]*SectorSnapshot),
				}
				for _, s := range r.Sectors {
					regions[r.RegionID].Sectors[s] = &SectorSnapshot{
						Setor: s, Status: "unknown",
					}
				}
			}
			regionsMu.Unlock()
			fmt.Printf("   ✅ %d regionais restaurados\n", len(storedRegions))
		}

		// Restaura sectormap
		storedSectors, err := redisstore.LoadSectorMap(redisCtx)
		if err == nil && len(storedSectors) > 0 {
			sectorMapMu.Lock()
			for setor, regionID := range storedSectors {
				sectorMap[setor] = regionID
			}
			sectorMapMu.Unlock()
			fmt.Printf("   ✅ %d setores restaurados\n", len(storedSectors))
		}

		// FASE 6: Assina alertas de todos os regionais
		redisstore.SubscribeAlerts(redisCtx, func(msg redisstore.PubSubMessage) {
			fmt.Printf("🚨 [PubSub] Alerta de %s: %s\n", msg.Source, msg.Name)
			pushEvent("PUBSUB_ALERT", map[string]interface{}{
				"source": msg.Source, "type": msg.Name, "payload": msg.Payload,
			})
		})

		// FASE 6: Assina resumos de todos os regionais via Pub/Sub (complementa TCP)
		redisstore.SubscribeAllSummaries(redisCtx, func(msg redisstore.PubSubMessage) {
			fmt.Printf("📡 [PubSub] Resumo de %s via Pub/Sub\n", msg.Source)
		})

		fmt.Println("✅ [Commander] Estado Redis restaurado")
	}

	myID := "commander"
	electionMgr = shared.NewElectionManager(myID, COMMANDER_RANK, nil)
	electionMgr.SetCoordinator(myID)
	electionMgr.SetNetworkCallbacks(
		func(target string) {},
		func(target string) {},
		func(target string) {
			// Quando volta e vence eleição, anuncia a todos os regionais
			regionsMu.RLock()
			for rID := range regions {
				msg := shared.NewMessage(shared.TypeEvent, "coordinator", myID,
					map[string]interface{}{"candidate_id": myID, "target": "regional:" + rID})
				sendToRegion(rID, msg)
			}
			regionsMu.RUnlock()
		},
	)

	startWorkflow()
	go startHTTPServer()

	ln, err := net.Listen("tcp", ":"+tcpPort)
	if err != nil {
		fmt.Printf("❌ TCP :%s → %v\n", tcpPort, err)
		os.Exit(1)
	}
	defer ln.Close()

	ip := getLocalIP()
	fmt.Printf("\n🚀 Comandante pronto!\n")
	fmt.Printf("   📡 TCP (regionais):      %s:%s\n", ip, tcpPort)
	fmt.Printf("   🌐 HTTP (API/Dashboard): http://%s:%s\n", ip, httpPort)
	fmt.Println("\n   Configure os regionais com:")
	fmt.Printf("   COMMANDER=%s:%s REGION_ID=A RANK=2 LAT=-18.70 LON=-47.48 go run regional.go\n\n", ip, tcpPort)
	fmt.Println("   Aguardando regionais...")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\n🛑 Comandante encerrando...")
		redisstore.Close() // fecha conexão Redis graciosamente
		ln.Close()
		os.Exit(0)
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		fmt.Printf("🔌 [Commander] Nova conexão de regional: %s\n", conn.RemoteAddr())
		go handleRegionConn(conn)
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

var _ = strings.TrimPrefix
