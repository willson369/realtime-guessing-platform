package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/willson369/realtime-guessing-platform/internal/betting"
	"github.com/willson369/realtime-guessing-platform/internal/checkin"
	"github.com/willson369/realtime-guessing-platform/internal/config"
	"github.com/willson369/realtime-guessing-platform/internal/danmaku"
	"github.com/willson369/realtime-guessing-platform/internal/gateway"
	"github.com/willson369/realtime-guessing-platform/internal/httpserver"
	"github.com/willson369/realtime-guessing-platform/internal/lottery"
	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/ranking"
	"github.com/willson369/realtime-guessing-platform/internal/uv"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

func main() {
	cfg := config.FromEnv()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Printf("redis ping failed (%s): %v — ranking/checkin/uv/lottery need Redis", cfg.RedisAddr, err)
	}

	broker := mq.NewBroker(1)
	prodCfg := mq.ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1}

	var fanout *mq.Fanout
	var kafkaConsumers []func()
	if cfg.KafkaEnabled {
		log.Printf("kafka enabled brokers=%v acks=all idempotent-retries=on", cfg.KafkaBrokers)
		danP := mq.NewKafkaProducer(cfg.KafkaBrokers, mq.TopicDanmaku)
		betP := mq.NewKafkaProducer(cfg.KafkaBrokers, mq.TopicBets)
		dlqP := mq.NewKafkaProducer(cfg.KafkaBrokers, mq.TopicDLQ)
		fanout = &mq.Fanout{Danmaku: danP, Bets: betP, DLQ: dlqP}
		defer danP.Close()
		defer betP.Close()
		defer dlqP.Close()
	} else {
		log.Printf("kafka disabled; using in-process broker with acks=all + idempotent producer")
		fanout = &mq.Fanout{
			Danmaku: mq.NewProducer(broker, "danmaku-p", prodCfg),
			Bets:    mq.NewProducer(broker, "bets-p", prodCfg),
			DLQ:     mq.NewProducer(broker, "dlq-p", prodCfg),
		}
	}

	hub := ws.NewHub()
	rank := ranking.NewStore(rdb, &ranking.MemoryJournal{})
	limiter := gateway.NewLimiter(cfg.BetQPSLimit)
	breaker := gateway.NewBreaker(cfg.BreakerFailures, cfg.BreakerTimeout)
	bets := betting.New(rank, fanout, hub, limiter, breaker)
	uvs := uv.New(rdb)
	dmk := danmaku.New(fanout, hub, uvs, &danmaku.MemoryStore{})
	idem := mq.NewRedisIdempotency(rdb, 24*time.Hour)

	deps := httpserver.Deps{
		Cfg:     cfg,
		Redis:   rdb,
		Broker:  broker,
		Fanout:  fanout,
		Hub:     hub,
		Rank:    rank,
		Checkin: checkin.New(rdb),
		UV:      uvs,
		Lottery: lottery.New(rdb),
		Betting: bets,
		Danmaku: dmk,
		Idem:    idem,
		Limiter: limiter,
		Breaker: breaker,
	}

	if cfg.KafkaEnabled {
		betC := mq.NewKafkaConsumer(cfg.KafkaBrokers, mq.TopicBets, "guessing-bets", bets.HandleMQ, idem, fanout.DLQ)
		danC := mq.NewKafkaConsumer(cfg.KafkaBrokers, mq.TopicDanmaku, "guessing-danmaku", dmk.HandleMQ, idem, fanout.DLQ)
		go func() { log.Printf("bets consumer: %v", betC.Run(ctx)) }()
		go func() { log.Printf("danmaku consumer: %v", danC.Run(ctx)) }()
		kafkaConsumers = append(kafkaConsumers, func() { _ = betC.Close() }, func() { _ = danC.Close() })
		defer func() {
			for _, c := range kafkaConsumers {
				c()
			}
		}()
	} else {
		httpserver.StartWorkers(ctx, deps)
	}

	engine := httpserver.New(deps)
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: engine}
	go func() {
		log.Printf("listening on %s", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_ = srv.Shutdown(shutdown)
}
