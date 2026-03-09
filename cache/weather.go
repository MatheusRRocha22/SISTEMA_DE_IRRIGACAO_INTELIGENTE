package cache

// ============================================================================
// FASE 1 — Cache de Previsão Meteorológica
// ============================================================================
// Problema: cada regional chama fetchWeather() independentemente a cada
// WEATHER_INTERVAL (10 min), mesmo que outro regional já tenha buscado
// a previsão para a mesma lat/lon (ex: zona migrada).
//
// Solução: Redis como cache compartilhado com TTL = WEATHER_INTERVAL.
// - GET forecast:{lat}:{lon}  → hit: retorna JSON; miss: busca API e salva
// - SETEX com TTL de 10 min garante dado fresco sem chamadas redundantes
//
// Circuit breaker: se Redis estiver offline, o fallback é a chamada direta
// à API sem cache — comportamento idêntico ao original.
// ============================================================================

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"irrigacao-distribuido/redisstore"
	"irrigacao-distribuido/shared"
)

const (
	weatherTTL    = 10 * time.Minute
	weatherPrefix = "forecast"
)

// weatherKey gera a chave Redis para uma lat/lon arredondada a 2 casas decimais.
// Arredondar evita chaves diferentes para coordenadas essencialmente iguais.
func weatherKey(lat, lon float64) string {
	latR := math.Round(lat*100) / 100
	lonR := math.Round(lon*100) / 100
	return fmt.Sprintf("%s:%.2f:%.2f", weatherPrefix, latR, lonR)
}

// GetForecast tenta buscar a previsão do cache Redis.
// Retorna (forecast, true) se encontrado, (zero, false) se miss ou Redis offline.
func GetForecast(ctx context.Context, lat, lon float64) (shared.WeatherForecast, bool) {
	rdb := redisstore.Client()
	if rdb == nil {
		return shared.WeatherForecast{}, false
	}

	key := weatherKey(lat, lon)
	val, err := rdb.Get(ctx, key).Result()
	if err != nil {
		// redis.Nil = miss normal; outros erros = Redis offline
		return shared.WeatherForecast{}, false
	}

	var fc shared.WeatherForecast
	if err := json.Unmarshal([]byte(val), &fc); err != nil {
		return shared.WeatherForecast{}, false
	}

	fmt.Printf("🎯 [WeatherCache] HIT lat=%.2f lon=%.2f (zona=%s, válido até %s)\n",
		lat, lon, fc.OrigemZona,
		fc.FetchedAt.Add(weatherTTL).Format("15:04:05"))
	return fc, true
}

// SetForecast salva a previsão no Redis com TTL de WEATHER_INTERVAL.
// Falha silenciosa se Redis estiver offline (não afeta o fluxo principal).
func SetForecast(ctx context.Context, fc shared.WeatherForecast) {
	rdb := redisstore.Client()
	if rdb == nil {
		return
	}

	data, err := json.Marshal(fc)
	if err != nil {
		return
	}

	key := weatherKey(fc.Lat, fc.Lon)
	if err := rdb.Set(ctx, key, data, weatherTTL).Err(); err != nil {
		fmt.Printf("⚠️  [WeatherCache] Falha ao salvar lat=%.2f lon=%.2f: %v\n",
			fc.Lat, fc.Lon, err)
		return
	}

	fmt.Printf("💾 [WeatherCache] SAVED lat=%.2f lon=%.2f TTL=%v zona=%s\n",
		fc.Lat, fc.Lon, weatherTTL, fc.OrigemZona)
}

// InvalidateForecast remove a previsão do cache (ex: ao migrar zona).
func InvalidateForecast(ctx context.Context, lat, lon float64) {
	rdb := redisstore.Client()
	if rdb == nil {
		return
	}
	rdb.Del(ctx, weatherKey(lat, lon))
}
