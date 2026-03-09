package redisstore

// ============================================================================
// Problema: ao reiniciar o comandante, todo estado é perdido.
// Regionais precisam re-registrar tudo do zero — setor map, info de regiões,
// setores originais. Durante esse intervalo, o workflow de irrigação fica cego.
//
// Solução: espelhar o estado crítico em Redis usando Hashes e Lists.
//
// Estruturas:
//   region:{id}              → Hash com campos: status, tcp_addr, rank, lat, lon, last_seen
//   sectormap                → Hash setor → regionID
//   original_sectors:{id}    → List de setores originais do regional
//   region_ids               → Set com IDs de todos os regionais conhecidos
//
// Fluxo de inicialização do comandante:
//   1. Ao iniciar: LoadAllRegions() → reconstrói maps em memória
//   2. Durante operação: SaveRegion() e UpdateSectorMap() espelham cada write
//   3. Ao detectar falha: UpdateRegionStatus() marca offline no Redis também
//
// Os maps em memória continuam sendo a fonte de verdade para leituras
// rápidas (sem latência de rede); o Redis é a fonte de verdade para
// persistência após reinicialização.
// ============================================================================

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

const (
	regionPrefix          = "region"
	sectorMapKey          = "sectormap"
	originalSectorsPrefix = "original_sectors"
	regionIDsKey          = "region_ids"
)

// RegionState é o estado persistido de um regional no Redis.
type RegionState struct {
	RegionID string    `json:"region_id"`
	TCPAddr  string    `json:"tcp_addr"`
	Rank     int       `json:"rank"`
	Status   string    `json:"status"`
	Lat      float64   `json:"lat"`
	Lon      float64   `json:"lon"`
	LastSeen time.Time `json:"last_seen"`
	Sectors  []string  `json:"sectors"`
}

// SaveRegion persiste o estado de um regional.
func SaveRegion(ctx context.Context, r RegionState) {
	rdb := Client()
	if rdb == nil {
		return
	}

	key := fmt.Sprintf("%s:%s", regionPrefix, r.RegionID)
	data, _ := json.Marshal(r)

	pipe := rdb.Pipeline()
	pipe.Set(ctx, key, data, 7*24*time.Hour)
	pipe.SAdd(ctx, regionIDsKey, r.RegionID)
	pipe.Expire(ctx, regionIDsKey, 7*24*time.Hour)
	if _, err := pipe.Exec(ctx); err != nil {
		fmt.Printf("⚠️  [StateStore] Falha ao salvar região %s: %v\n", r.RegionID, err)
	}
}

// UpdateRegionStatus atualiza apenas o status e last_seen de um regional.
// Mais eficiente do que reescrever o registro completo a cada heartbeat.
func UpdateRegionStatus(ctx context.Context, regionID, status string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	key := fmt.Sprintf("%s:%s", regionPrefix, regionID)

	// Lê, atualiza e salva de volta
	val, err := rdb.Get(ctx, key).Result()
	if err != nil {
		return
	}
	var r RegionState
	if err := json.Unmarshal([]byte(val), &r); err != nil {
		return
	}
	r.Status = status
	r.LastSeen = time.Now()
	data, _ := json.Marshal(r)
	rdb.Set(ctx, key, data, 7*24*time.Hour)
}

// LoadAllRegions carrega todos os regionais do Redis.
// Usado na inicialização do comandante para restaurar estado.
func LoadAllRegions(ctx context.Context) ([]RegionState, error) {
	rdb := Client()
	if rdb == nil {
		return nil, fmt.Errorf("redis offline")
	}

	ids, err := rdb.SMembers(ctx, regionIDsKey).Result()
	if err != nil || len(ids) == 0 {
		return nil, nil
	}

	out := make([]RegionState, 0, len(ids))
	for _, id := range ids {
		key := fmt.Sprintf("%s:%s", regionPrefix, id)
		val, err := rdb.Get(ctx, key).Result()
		if err != nil {
			continue
		}
		var r RegionState
		if err := json.Unmarshal([]byte(val), &r); err == nil {
			out = append(out, r)
		}
	}

	fmt.Printf("♻️  [StateStore] Restaurados %d regionais do Redis\n", len(out))
	return out, nil
}

// UpdateSectorMap atualiza o mapeamento setor → regionID no Redis.
// Chamado após register, migrate e sector_return.
func UpdateSectorMap(ctx context.Context, sectorToRegion map[string]string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	if len(sectorToRegion) == 0 {
		return
	}

	args := make([]interface{}, 0, len(sectorToRegion)*2)
	for setor, regionID := range sectorToRegion {
		args = append(args, setor, regionID)
	}
	if err := rdb.HSet(ctx, sectorMapKey, args...).Err(); err != nil {
		fmt.Printf("⚠️  [StateStore] Falha ao atualizar sectormap: %v\n", err)
	}
	rdb.Expire(ctx, sectorMapKey, 7*24*time.Hour)
}

// LoadSectorMap carrega o mapeamento completo setor → regionID do Redis.
func LoadSectorMap(ctx context.Context) (map[string]string, error) {
	rdb := Client()
	if rdb == nil {
		return nil, fmt.Errorf("redis offline")
	}

	result, err := rdb.HGetAll(ctx, sectorMapKey).Result()
	if err != nil {
		return nil, err
	}

	fmt.Printf("♻️  [StateStore] Restaurados %d setores do Redis\n", len(result))
	return result, nil
}

// SaveOriginalSectors persiste os setores originais de um regional.
// Só deve ser chamado na primeira vez (quando o regional se registra pela 1ª vez).
func SaveOriginalSectors(ctx context.Context, regionID string, sectors []string) {
	rdb := Client()
	if rdb == nil {
		return
	}

	key := fmt.Sprintf("%s:%s", originalSectorsPrefix, regionID)

	// Só salva se ainda não existe (setores originais são imutáveis)
	exists, _ := rdb.Exists(ctx, key).Result()
	if exists > 0 {
		return
	}

	pipe := rdb.Pipeline()
	for _, s := range sectors {
		pipe.RPush(ctx, key, s)
	}
	pipe.Expire(ctx, key, 30*24*time.Hour) // 30 dias
	pipe.Exec(ctx)
}

// LoadOriginalSectors retorna os setores originais de um regional.
func LoadOriginalSectors(ctx context.Context, regionID string) ([]string, error) {
	rdb := Client()
	if rdb == nil {
		return nil, fmt.Errorf("redis offline")
	}

	key := fmt.Sprintf("%s:%s", originalSectorsPrefix, regionID)
	result, err := rdb.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}
	return result, nil
}

// DeleteRegion remove um regional do Redis (usado em limpezas de teste).
func DeleteRegion(ctx context.Context, regionID string) {
	rdb := Client()
	if rdb == nil {
		return
	}
	rdb.Del(ctx, fmt.Sprintf("%s:%s", regionPrefix, regionID))
	rdb.SRem(ctx, regionIDsKey, regionID)
}
