package shared

import (
	"encoding/json"
	"time"
)

// ============================================================================
// PROTOCOLO DE COMUNICAÇÃO
// ============================================================================
// Define o formato de TODAS as mensagens trocadas no sistema distribuído.
//
// Diferencia explicitamente:
//   event:   algo que ACONTECEU (notificação assíncrona, fire-and-forget)
//   command: algo que deve ser FEITO (ação solicitada a um processo)
//   request: pedido que espera reply (ex: mutex request)
//   reply:   resposta direta a um request (ex: mutex grant)
//
// Arquitetura de mensagens:
//   sensor  → regional : sensor_register, sensor_reading, mutex_request/release
//   regional→ sensor   : irrigate, stop_irrigate, mutex_grant
//   regional→ commander: region_summary (com previsão local), region_register
//   commander→regional : global_irrigate, sector_migrate (com lat/lon da zona)
//                        sector_return (devolve setores ao regional recuperado)
//   servidor→servidor  : election, election_ok, coordinator, heartbeat_srv
//                        commander_duties_activate (regional assume liderança)
//                        region_recovered (regional volta após falha)
// ============================================================================

type MessageType string

const (
	TypeEvent   MessageType = "event"
	TypeCommand MessageType = "command"
	TypeRequest MessageType = "request"
	TypeReply   MessageType = "reply"
)

// Message é a estrutura base de TODAS as comunicações do sistema.
type Message struct {
	ID        string         `json:"id"`
	Type      MessageType    `json:"type"`
	Name      string         `json:"name"`
	Source    string         `json:"source"`
	Target    string         `json:"target,omitempty"`
	Timestamp time.Time      `json:"timestamp"`
	Payload   interface{}    `json:"payload"`
	Lamport   int            `json:"lamport"`
	Vector    map[string]int `json:"vector"`
}

// ---- Payloads tipados -------------------------------------------------------

type SensorRegisterPayload struct {
	Setor   string `json:"setor"`
	Version string `json:"version"`
}

type SensorReadingPayload struct {
	Setor         string  `json:"setor"`
	Umidade       float64 `json:"umidade"`
	AguaNoSolo    float64 `json:"agua_no_solo"`
	Irrigando     bool    `json:"irrigando"`
	TempoRestante int64   `json:"tempo_restante"`
}

type HeartbeatPayload struct {
	Status  string `json:"status"`
	Uptime  int64  `json:"uptime"`
	TxCount int64  `json:"tx_count"`
}

type IrrigatePayload struct {
	Volume float64 `json:"volume"`
	Motivo string  `json:"motivo"`
}

type MutexPayload struct {
	ResourceID string `json:"resource_id"`
	Timestamp  int    `json:"timestamp"`
	ProcessID  string `json:"process_id"`
}

// WeatherForecast contém a previsão meteorológica de uma zona geográfica.
// Consultada pelo Regional com sua própria LAT/LON e enviada ao Comandante
// dentro do RegionSummaryPayload para que ele tome decisões informadas.
// Se o regional absorveu setores migrados, inclui uma previsão por zona.
type WeatherForecast struct {
	Lat         float64   `json:"lat"`
	Lon         float64   `json:"lon"`
	VaiChover   bool      `json:"vai_chover"`
	Intensidade string    `json:"intensidade"` // "nenhuma", "fraca", "moderada", "forte"
	TotalChuva  float64   `json:"total_chuva"` // mm nas próximas 6h
	FetchedAt   time.Time `json:"fetched_at"`
	OrigemZona  string    `json:"origem_zona"` // ex: "A", "migrated_from_B"
}

// SectorSummary: estado resumido de um setor para o comandante
type SectorSummary struct {
	Setor     string  `json:"setor"`
	Umidade   float64 `json:"umidade"`
	Irrigando bool    `json:"irrigando"`
	Status    string  `json:"status"`
	// Zona geográfica a que este setor pertence (pode diferir do regional atual após migração)
	ZonaOrigem string `json:"zona_origem"`
}

// RegionSummaryPayload: resumo enviado pelo regional ao comandante.
// Inclui previsões meteorológicas por zona — uma para a zona própria,
// mais uma para cada zona migrada que o regional esteja gerenciando.
type RegionSummaryPayload struct {
	RegionID       string          `json:"region_id"`
	Sectors        []SectorSummary `json:"sectors"`
	MutexHolder    string          `json:"mutex_holder"`
	OnlineSensors  int             `json:"online_sensors"`
	OfflineSensors int             `json:"offline_sensors"`
	// Uma previsão por zona geográfica. O comandante usa cada previsão
	// para decidir a irrigação dos setores daquela zona especificamente.
	Forecasts []WeatherForecast `json:"forecasts"`
}

// RegionRegisterPayload: regional se registra no comandante.
// Inclui lat/lon para que o comandante saiba a localização da zona.
type RegionRegisterPayload struct {
	RegionID string   `json:"region_id"`
	Sectors  []string `json:"sectors"`
	TCPAddr  string   `json:"tcp_addr"`
	Rank     int      `json:"rank"`
	Lat      float64  `json:"lat"`
	Lon      float64  `json:"lon"`
}

// SectorMigratePayload: comandante ordena migração de setores.
// Inclui lat/lon da zona que caiu para que o regional destino consulte
// a previsão meteorológica correta daquela área geográfica.
type SectorMigratePayload struct {
	Sectors        []string `json:"sectors"`
	FromRegion     string   `json:"from_region"`
	ToRegion       string   `json:"to_region"`
	SensorFallback string   `json:"sensor_fallback"`
	OriginLat      float64  `json:"origin_lat"` // lat da zona que caiu
	OriginLon      float64  `json:"origin_lon"` // lon da zona que caiu
}

// SectorReturnPayload: comandante ordena devolução de setores ao regional
// que voltou online. O regional que segurava os setores migrados deve soltar.
type SectorReturnPayload struct {
	Sectors    []string `json:"sectors"`
	ToRegion   string   `json:"to_region"`   // regional que recuperou
	ToTCPAddr  string   `json:"to_tcp_addr"` // endereço do regional recuperado
	FromRegion string   `json:"from_region"` // regional que estava segurando
}

// GlobalIrrigatePayload: comandante envia decisão a um regional.
type GlobalIrrigatePayload struct {
	Setor  string  `json:"setor"`
	Volume float64 `json:"volume"`
	Motivo string  `json:"motivo"`
}

// ElectionPayload: mensagens de eleição entre servidores
type ElectionPayload struct {
	CandidateID string `json:"candidate_id"`
	Rank        int    `json:"rank"`
}

// AlertPayload: alertas do sistema
type AlertPayload struct {
	Setor    string  `json:"setor"`
	Tipo     string  `json:"tipo"`
	Valor    float64 `json:"valor"`
	Mensagem string  `json:"mensagem"`
}

// CommanderDutiesPayload: enviado pelo regional eleito para informar os demais
// que ele agora exerce as funções do comandante. Os outros regionais
// devem reconectar neste novo endereço.
type CommanderDutiesPayload struct {
	NewCommanderID   string `json:"new_commander_id"`   // ex: "regional:B"
	NewCommanderAddr string `json:"new_commander_addr"` // ex: "192.168.1.11:5000"
	Reason           string `json:"reason"`
}

// RegionRecoveredPayload: enviado pelo regional que voltou online.
// Informa o coordenador atual que está de volta e quer retomar seus setores.
type RegionRecoveredPayload struct {
	RegionID       string   `json:"region_id"`
	TCPAddr        string   `json:"tcp_addr"`
	Rank           int      `json:"rank"`
	Lat            float64  `json:"lat"`
	Lon            float64  `json:"lon"`
	ClaimedSectors []string `json:"claimed_sectors"` // setores originais deste regional
}

// ---- Helpers ---------------------------------------------------------------

func (m *Message) Serialize() ([]byte, error) {
	return json.Marshal(m)
}

func Deserialize(data []byte) (*Message, error) {
	var msg Message
	err := json.Unmarshal(data, &msg)
	return &msg, err
}

func NewMessage(msgType MessageType, name, source string, payload interface{}) *Message {
	return &Message{
		ID:        generateID(),
		Type:      msgType,
		Name:      name,
		Source:    source,
		Timestamp: time.Now(),
		Payload:   payload,
		Lamport:   0,
		Vector:    make(map[string]int),
	}
}

func generateID() string {
	return time.Now().Format("20060102150405.000000000")
}
