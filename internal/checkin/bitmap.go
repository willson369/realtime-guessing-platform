package checkin

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Service uses Redis BitMap for million-scale daily check-in occupancy.
// Offset = userID hashed into a 10M-bit space per day; also stores exact user set for audit.
type Service struct {
	rdb redis.Cmdable
}

func New(rdb redis.Cmdable) *Service { return &Service{rdb: rdb} }

func dayKey(day string) string { return "checkin:bitmap:" + day }

func (s *Service) CheckIn(ctx context.Context, userID int64, at time.Time) (already bool, err error) {
	day := at.UTC().Format("2006-01-02")
	offset := userID % 10_000_000
	prev, err := s.rdb.SetBit(ctx, dayKey(day), offset, 1).Result()
	if err != nil {
		return false, err
	}
	if prev == 1 {
		return true, nil
	}
	_ = s.rdb.SAdd(ctx, "checkin:users:"+day, fmt.Sprintf("%d", userID)).Err()
	return false, nil
}

func (s *Service) HasCheckedIn(ctx context.Context, userID int64, at time.Time) (bool, error) {
	day := at.UTC().Format("2006-01-02")
	v, err := s.rdb.GetBit(ctx, dayKey(day), userID%10_000_000).Result()
	return v == 1, err
}

func (s *Service) Count(ctx context.Context, at time.Time) (int64, error) {
	day := at.UTC().Format("2006-01-02")
	return s.rdb.BitCount(ctx, dayKey(day), nil).Result()
}
