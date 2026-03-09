package redisstore

// ============================================================================
// CONEXÃO REDIS — Singleton com Circuit Breaker
// ============================================================================
// Centraliza a conexão Redis para todos os módulos do redisstore.
//
// Variáveis de ambiente:
//   REDIS_ADDR=localhost:6379   → endereço do Redis
//   REDIS_PASSWORD=             → senha (vazio = sem autenticação)
//   REDIS_DB=0                  → database Redis (0-15)
//   REDIS_DISABLE=false         → desabilita Redis completamente (modo legado)
//
// Circuit breaker:
//   - Se Redis estiver offline na inicialização, o sistema continua em
//     "modo degradado": todas as funções de cache/store fazem no-op.
//   - Client() retorna nil quando Redis está offline.
//   - Cada módulo verifica if rdb == nil e aplica fallback.
//   - Tentativa de reconexão a cada 30s em background.
//
// Uso:
//   rdb := redisstore.Client()
//   if rdb == nil { /* fallback */ }
//   rdb.Set(ctx, "key", "value", ttl)
// ============================================================================

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	once      sync.Once
	rdbClient *redis.Client
	disabled  bool
	mu        sync.RWMutex
)

// Init inicializa a conexão Redis. Deve ser chamado no main() antes de usar
// qualquer função do redisstore.
//
// Retorna true se a conexão foi estabelecida com sucesso.
// Retorna false se Redis estiver offline ou REDIS_DISABLE=true.
func Init(ctx context.Context) bool {
	if os.Getenv("REDIS_DISABLE") == "true" {
		fmt.Println("⚠️  [Redis] REDIS_DISABLE=true — modo sem Redis ativo")
		disabled = true
		return false
	}

	addr := getEnvDefault("REDIS_ADDR", "localhost:6379")
	password := os.Getenv("REDIS_PASSWORD")
	db, _ := strconv.Atoi(getEnvDefault("REDIS_DB", "0"))

	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   2,
	})

	// Testa conexão com PING
	if err := client.Ping(ctx).Err(); err != nil {
		fmt.Printf("⚠️  [Redis] Offline (%s): %v — modo degradado ativo\n", addr, err)
		fmt.Println("   Todas as funcionalidades Redis serão desabilitadas.")
		fmt.Println("   O sistema continua operando em modo legado (in-memory).")
		client.Close()

		// Inicia tentativa de reconexão em background
		go retryConnect(addr, password, db)
		return false
	}

	mu.Lock()
	rdbClient = client
	mu.Unlock()

	fmt.Printf("✅ [Redis] Conectado em %s (db=%d)\n", addr, db)

	// Inicia monitor de saúde em background
	go healthMonitor(ctx, addr, password, db)

	return true
}

// Client retorna o cliente Redis ou nil se offline/desabilitado.
// Circuit breaker: chamadores devem verificar nil antes de usar.
func Client() *redis.Client {
	if disabled {
		return nil
	}
	mu.RLock()
	defer mu.RUnlock()
	return rdbClient
}

// IsOnline retorna true se Redis está conectado e respondendo.
func IsOnline() bool {
	rdb := Client()
	if rdb == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	return rdb.Ping(ctx).Err() == nil
}

// Close fecha a conexão Redis graciosamente.
func Close() {
	mu.Lock()
	defer mu.Unlock()
	if rdbClient != nil {
		rdbClient.Close()
		rdbClient = nil
	}
}

// retryConnect tenta reconectar a cada 30s quando Redis está offline.
func retryConnect(addr, password string, db int) {
	for {
		time.Sleep(30 * time.Second)

		mu.RLock()
		isConnected := rdbClient != nil
		mu.RUnlock()

		if isConnected {
			return // Já reconectou
		}

		client := redis.NewClient(&redis.Options{
			Addr:        addr,
			Password:    password,
			DB:          db,
			DialTimeout: 3 * time.Second,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := client.Ping(ctx).Err()
		cancel()

		if err != nil {
			client.Close()
			continue
		}

		mu.Lock()
		rdbClient = client
		mu.Unlock()

		fmt.Printf("✅ [Redis] Reconectado em %s após falha\n", addr)
		return
	}
}

// healthMonitor verifica a saúde do Redis a cada 60s e reconecta se necessário.
func healthMonitor(ctx context.Context, addr, password string, db int) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			mu.RLock()
			client := rdbClient
			mu.RUnlock()

			if client == nil {
				continue
			}

			pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := client.Ping(pingCtx).Err()
			cancel()

			if err != nil {
				fmt.Printf("⚠️  [Redis] Health check falhou: %v — tentando reconectar\n", err)
				mu.Lock()
				rdbClient = nil
				mu.Unlock()
				client.Close()
				go retryConnect(addr, password, db)
			}

		case <-ctx.Done():
			return
		}
	}
}

func getEnvDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
