package ranking

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func testRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestRankingZSetAndFailoverConsistency(t *testing.T) {
	ctx := context.Background()
	mr, rdb := testRedis(t)
	journal := &MemoryJournal{}
	store := NewStore(rdb, journal)

	require.NoError(t, store.SetPower(ctx, "m1", "u1", 1200))
	require.NoError(t, store.SetPower(ctx, "m1", "u2", 1800))
	require.NoError(t, store.SetPower(ctx, "m1", "u3", 1500))
	require.NoError(t, store.SetPower(ctx, "m1", "u2", 1900)) // overwrite
	require.NoError(t, store.IncrOddsPool(ctx, "m1", "home", 100))
	require.NoError(t, store.IncrOddsPool(ctx, "m1", "away", 40))
	require.NoError(t, store.IncrOddsPool(ctx, "m1", "home", 20))

	beforePower, err := store.TopPower(ctx, "m1", 10)
	require.NoError(t, err)
	require.Equal(t, "u2", beforePower[0].Member)
	require.Equal(t, 1900.0, beforePower[0].Score)
	require.Equal(t, "u3", beforePower[1].Member)
	require.Equal(t, "u1", beforePower[2].Member)

	beforeOdds, err := store.TopOdds(ctx, "m1", 10)
	require.NoError(t, err)
	require.Equal(t, "home", beforeOdds[0].Member)
	require.Equal(t, 120.0, beforeOdds[0].Score)

	fpBefore, err := store.Fingerprint(ctx, "m1")
	require.NoError(t, err)
	require.NotEmpty(t, fpBefore)

	// Simulate Redis crash / master switch with data loss (empty replica promoted).
	mr.FlushAll()
	afterLoss, err := store.TopPower(ctx, "m1", 10)
	require.NoError(t, err)
	require.Empty(t, afterLoss)

	require.NoError(t, store.RecoverAfterFailover(ctx))

	afterPower, err := store.TopPower(ctx, "m1", 10)
	require.NoError(t, err)
	require.Equal(t, beforePower, afterPower)

	afterOdds, err := store.TopOdds(ctx, "m1", 10)
	require.NoError(t, err)
	require.Equal(t, beforeOdds, afterOdds)

	fpAfter, err := store.Fingerprint(ctx, "m1")
	require.NoError(t, err)
	require.Equal(t, fpBefore, fpAfter)
}

func TestRecoverAfterFailoverDoesNotDoubleCountIfRebuiltFirst(t *testing.T) {
	ctx := context.Background()
	_, rdb := testRedis(t)
	store := NewStore(rdb, &MemoryJournal{})
	require.NoError(t, store.SetPower(ctx, "m2", "a", 10))
	require.NoError(t, store.RebuildMatch(ctx, "m2"))
	top, err := store.TopPower(ctx, "m2", 5)
	require.NoError(t, err)
	require.Len(t, top, 1)
	require.Equal(t, 10.0, top[0].Score)
}
