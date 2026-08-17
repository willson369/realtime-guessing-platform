package checkin

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestBitMapCheckIn(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	s := New(rdb)
	ctx := context.Background()
	now := time.Date(2026, 8, 17, 12, 0, 0, 0, time.UTC)

	already, err := s.CheckIn(ctx, 42, now)
	require.NoError(t, err)
	require.False(t, already)

	already, err = s.CheckIn(ctx, 42, now)
	require.NoError(t, err)
	require.True(t, already)

	ok, err := s.HasCheckedIn(ctx, 42, now)
	require.NoError(t, err)
	require.True(t, ok)

	n, err := s.Count(ctx, now)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	_, err = s.CheckIn(ctx, 7, now)
	require.NoError(t, err)
	n, err = s.Count(ctx, now)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
}
