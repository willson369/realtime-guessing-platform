package uv

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestHyperLogLogUV(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	s := New(rdb)
	ctx := context.Background()
	require.NoError(t, s.Hit(ctx, "room-1", "v1"))
	require.NoError(t, s.Hit(ctx, "room-1", "v2"))
	require.NoError(t, s.Hit(ctx, "room-1", "v1"))
	n, err := s.Count(ctx, "room-1")
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
}
