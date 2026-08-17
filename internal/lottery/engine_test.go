package lottery

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func engine(t *testing.T) (*Engine, *redis.Client) {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb), rdb
}

func TestCommitRevealRecompute(t *testing.T) {
	ctx := context.Background()
	e, _ := engine(t)
	act, err := e.Create(ctx, "act1", "live-drop", 10, 10, []Prize{{ID: "p1", Name: "skin", Stock: 100}})
	require.NoError(t, err)
	require.Len(t, act.Commitment, 64)
	require.Empty(t, act.Seed)

	pub, err := e.PublicActivity(ctx, "act1")
	require.NoError(t, err)
	require.Empty(t, pub.Seed)
	require.Equal(t, act.Commitment, pub.Commitment)

	tickets := []Ticket{
		{TicketID: "t1", UserID: "u1", DeviceID: "d1"},
		{TicketID: "t2", UserID: "u2", DeviceID: "d2"},
		{TicketID: "t3", UserID: "u3", DeviceID: "d3"},
	}
	live := map[string]*DrawResult{}
	for _, tk := range tickets {
		r, err := e.Draw(ctx, "act1", "p1", tk)
		require.NoError(t, err)
		live[tk.TicketID] = r
	}

	_, err = e.Recompute(ctx, "act1", tickets, "p1")
	require.ErrorIs(t, err, ErrNotRevealed)

	revealed, err := e.Reveal(ctx, "act1")
	require.NoError(t, err)
	require.NotEmpty(t, revealed.Seed)
	require.Equal(t, commitOf(revealed.Seed), revealed.Commitment)

	recomputed, err := e.Recompute(ctx, "act1", tickets, "p1")
	require.NoError(t, err)
	require.Len(t, recomputed, 3)
	for _, r := range recomputed {
		require.Equal(t, live[r.TicketID].Score, r.Score)
		require.Equal(t, live[r.TicketID].Won, r.Won)
	}

	// Same seed + same tickets always produce the same scores.
	again, err := e.Recompute(ctx, "act1", tickets, "p1")
	require.NoError(t, err)
	require.Equal(t, recomputed, again)
}

func TestStockDECRAndReconcile(t *testing.T) {
	ctx := context.Background()
	e, rdb := engine(t)
	_, err := e.Create(ctx, "act2", "drop", 1000, 1000, []Prize{{ID: "p1", Name: "box", Stock: 2}})
	require.NoError(t, err)

	// Force wins by using tickets whose HMAC score % 1000 < 200, or exhaust via many draws.
	won := 0
	for i := 0; i < 80; i++ {
		tk := Ticket{TicketID: fmtTicket(i), UserID: fmtUser(i), DeviceID: fmtDev(i)}
		r, err := e.Draw(ctx, "act2", "p1", tk)
		require.NoError(t, err)
		if r.Won {
			won++
		}
	}
	require.LessOrEqual(t, won, 2)
	stock, err := rdb.Get(ctx, stockKey("act2", "p1")).Int64()
	require.NoError(t, err)
	require.GreaterOrEqual(t, stock, int64(0))

	rec, err := e.ReconcileInventory(ctx, "act2")
	require.NoError(t, err)
	require.Len(t, rec.Prizes, 1)
	require.Equal(t, int64(0), rec.Prizes[0].Drift)
	require.Equal(t, rec.Prizes[0].Awarded, int64(won))
}

func TestS3BlacklistAndLimits(t *testing.T) {
	ctx := context.Background()
	e, _ := engine(t)
	_, err := e.Create(ctx, "act3b", "drop", 1, 1, []Prize{{ID: "p1", Name: "box", Stock: 50}})
	require.NoError(t, err)
	_, err = e.Draw(ctx, "act3b", "p1", Ticket{TicketID: "a", UserID: "u1", DeviceID: "d1"})
	require.NoError(t, err)
	_, err = e.Draw(ctx, "act3b", "p1", Ticket{TicketID: "b", UserID: "u1", DeviceID: "d2"})
	require.ErrorIs(t, err, ErrRateLimited)

	require.NoError(t, e.Blacklist(ctx, "act3b", "u9"))
	_, err = e.Draw(ctx, "act3b", "p1", Ticket{TicketID: "c", UserID: "u9", DeviceID: "d9"})
	require.ErrorIs(t, err, ErrBlacklisted)
}

func TestDrawIdempotentByTicketID(t *testing.T) {
	ctx := context.Background()
	e, _ := engine(t)
	_, err := e.Create(ctx, "act4", "drop", 10, 10, []Prize{{ID: "p1", Name: "box", Stock: 50}})
	require.NoError(t, err)
	tk := Ticket{TicketID: "same", UserID: "u1", DeviceID: "d1"}
	a, err := e.Draw(ctx, "act4", "p1", tk)
	require.NoError(t, err)
	b, err := e.Draw(ctx, "act4", "p1", tk)
	require.NoError(t, err)
	require.True(t, b.Duplicate)
	require.Equal(t, a.Score, b.Score)
	require.Equal(t, a.Won, b.Won)
}

func fmtTicket(i int) string { return "t-" + itoa(i) }
func fmtUser(i int) string   { return "u-" + itoa(i) }
func fmtDev(i int) string    { return "d-" + itoa(i) }

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}
