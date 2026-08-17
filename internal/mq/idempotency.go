package mq

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisIdempotency implements C2 with SETNX so consumer restarts still dedupe.
type RedisIdempotency struct {
	rdb redis.Cmdable
	ttl time.Duration
}

func NewRedisIdempotency(rdb redis.Cmdable, ttl time.Duration) *RedisIdempotency {
	if ttl == 0 {
		ttl = 24 * time.Hour
	}
	return &RedisIdempotency{rdb: rdb, ttl: ttl}
}

func (s *RedisIdempotency) key(topic, id string) string {
	return "mq:idem:" + topic + ":" + id
}

func (s *RedisIdempotency) Seen(ctx context.Context, topic, key string) (bool, error) {
	n, err := s.rdb.Exists(ctx, s.key(topic, key)).Result()
	return n == 1, err
}

func (s *RedisIdempotency) Remember(ctx context.Context, topic, key string) error {
	return s.rdb.SetNX(ctx, s.key(topic, key), "1", s.ttl).Err()
}

// KafkaTopics documents production topic names used by docker-compose Kafka.
var KafkaTopics = []string{TopicDanmaku, TopicBets, TopicDLQ}

// ProducerSettings is applied to the real Kafka writer (P2+P3).
type ProducerSettings struct {
	Brokers    []string
	AcksAll    bool // P2 RequiredAcks=WaitForAll / acks=all
	Idempotent bool // P3 enable.idempotence
}

// Fanout is a tiny helper so HTTP handlers can publish without knowing the broker.
type Fanout struct {
	Danmaku Producer
	Bets    Producer
	DLQ     Producer
}

func (f *Fanout) SendDanmaku(ctx context.Context, msg Message) error {
	msg.Topic = TopicDanmaku
	return f.Danmaku.Send(ctx, msg)
}

func (f *Fanout) SendBet(ctx context.Context, msg Message) error {
	msg.Topic = TopicBets
	return f.Bets.Send(ctx, msg)
}
