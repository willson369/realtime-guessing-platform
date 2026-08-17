package uv

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// Service uses HyperLogLog for approximate unique viewers per room.
type Service struct {
	rdb redis.Cmdable
}

func New(rdb redis.Cmdable) *Service { return &Service{rdb: rdb} }

func key(roomID string) string { return "uv:hll:" + roomID }

func (s *Service) Hit(ctx context.Context, roomID, viewerID string) error {
	return s.rdb.PFAdd(ctx, key(roomID), viewerID).Err()
}

func (s *Service) Count(ctx context.Context, roomID string) (int64, error) {
	return s.rdb.PFCount(ctx, key(roomID)).Result()
}
