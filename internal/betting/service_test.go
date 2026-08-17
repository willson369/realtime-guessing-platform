package betting

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/willson369/realtime-guessing-platform/internal/gateway"
	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/ranking"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

func TestPlaceRateLimited(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	broker := mq.NewBroker(1)
	p := mq.NewProducer(broker, "bets", mq.ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	fanout := &mq.Fanout{Bets: p, Danmaku: p, DLQ: p}
	s := New(ranking.NewStore(rdb, &ranking.MemoryJournal{}), fanout, ws.NewHub(), gateway.NewLimiter(1), gateway.NewBreaker(3, time.Second))

	require.NoError(t, s.Place(context.Background(), Bet{BetID: "1", MatchID: "m", UserID: "u", OptionID: "home", Amount: 1}))
	require.ErrorIs(t, s.Place(context.Background(), Bet{BetID: "2", MatchID: "m", UserID: "u", OptionID: "home", Amount: 1}), ErrRateLimited)
}

func TestOddsFallbackWhenBreakerOpen(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	broker := mq.NewBroker(1)
	p := mq.NewProducer(broker, "bets", mq.ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	s := New(ranking.NewStore(rdb, &ranking.MemoryJournal{}), &mq.Fanout{Bets: p, Danmaku: p, DLQ: p}, ws.NewHub(), gateway.NewLimiter(10), gateway.NewBreaker(1, time.Second))

	o := s.Odds(context.Background(), "no-pool")
	require.Equal(t, "static", o.Source)
	require.Equal(t, 1.85, o.Options["home"])
}
