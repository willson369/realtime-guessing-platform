package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/willson369/realtime-guessing-platform/internal/betting"
	"github.com/willson369/realtime-guessing-platform/internal/checkin"
	"github.com/willson369/realtime-guessing-platform/internal/config"
	"github.com/willson369/realtime-guessing-platform/internal/danmaku"
	"github.com/willson369/realtime-guessing-platform/internal/gateway"
	"github.com/willson369/realtime-guessing-platform/internal/lottery"
	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/ranking"
	"github.com/willson369/realtime-guessing-platform/internal/uv"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

func testDeps(t *testing.T) Deps {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	broker := mq.NewBroker(1)
	prodCfg := mq.ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1}
	fanout := &mq.Fanout{
		Danmaku: mq.NewProducer(broker, "danmaku-p", prodCfg),
		Bets:    mq.NewProducer(broker, "bets-p", prodCfg),
		DLQ:     mq.NewProducer(broker, "dlq-p", prodCfg),
	}
	hub := ws.NewHub()
	rank := ranking.NewStore(rdb, &ranking.MemoryJournal{})
	limiter := gateway.NewLimiter(20)
	breaker := gateway.NewBreaker(2, 30*time.Millisecond)
	bets := betting.New(rank, fanout, hub, limiter, breaker)
	uvs := uv.New(rdb)
	dmk := danmaku.New(fanout, hub, uvs, &danmaku.MemoryStore{})
	return Deps{
		Cfg:     config.Config{},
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
		Idem:    mq.NewMemoryIdempotency(),
		Limiter: limiter,
		Breaker: breaker,
	}
}

func TestOddsDegradeToStaticWhenRedisPoolMissing(t *testing.T) {
	d := testDeps(t)
	srv := httptest.NewServer(New(d))
	defer srv.Close()

	// No live pool → breaker records failures then returns static odds.
	var last betting.Odds
	for i := 0; i < 4; i++ {
		resp, err := http.Get(srv.URL + "/api/v1/odds/m-empty")
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&last))
		resp.Body.Close()
	}
	require.Equal(t, "static", last.Source)
	require.NotEmpty(t, last.Options["home"])
}

func TestBetQueuedThenConsumed(t *testing.T) {
	d := testDeps(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartWorkers(ctx, d)
	srv := httptest.NewServer(New(d))
	defer srv.Close()

	body, _ := json.Marshal(betting.Bet{BetID: "b1", MatchID: "m1", UserID: "u1", OptionID: "home", Amount: 50})
	resp, err := http.Post(srv.URL+"/api/v1/bets", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	resp.Body.Close()

	require.Eventually(t, func() bool {
		top, err := d.Rank.TopOdds(context.Background(), "m1", 5)
		return err == nil && len(top) == 1 && top[0].Score == 50
	}, 2*time.Second, 20*time.Millisecond)

	resp, err = http.Get(srv.URL + "/api/v1/odds/m1")
	require.NoError(t, err)
	var odds betting.Odds
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&odds))
	resp.Body.Close()
	require.Equal(t, "live", odds.Source)
}
