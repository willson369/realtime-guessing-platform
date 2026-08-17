package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr      string
	RedisAddr     string
	RedisPassword string
	KafkaBrokers  []string
	KafkaEnabled  bool

	BetQPSLimit     int
	BreakerFailures uint32
	BreakerTimeout  time.Duration
}

func FromEnv() Config {
	cfg := Config{
		HTTPAddr:        env("HTTP_ADDR", ":8080"),
		RedisAddr:       env("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   env("REDIS_PASSWORD", ""),
		KafkaEnabled:    env("KAFKA_ENABLED", "false") == "true",
		BetQPSLimit:     envInt("BET_QPS_LIMIT", 50),
		BreakerFailures: uint32(envInt("BREAKER_FAILURES", 5)),
		BreakerTimeout:  time.Duration(envInt("BREAKER_TIMEOUT_MS", 2000)) * time.Millisecond,
	}
	brokers := env("KAFKA_BROKERS", "127.0.0.1:9092")
	for _, b := range strings.Split(brokers, ",") {
		b = strings.TrimSpace(b)
		if b != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, b)
		}
	}
	return cfg
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
