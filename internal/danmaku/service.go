package danmaku

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/uv"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

type Comment struct {
	DanmakuID string `json:"danmakuId"`
	RoomID    string `json:"roomId"`
	UserID    string `json:"userId"`
	Text      string `json:"text"`
}

type Store interface {
	Save(ctx context.Context, c Comment) error
}

type MemoryStore struct {
	items []Comment
}

func (m *MemoryStore) Save(_ context.Context, c Comment) error {
	m.items = append(m.items, c)
	return nil
}

func (m *MemoryStore) All() []Comment { return m.items }

type Service struct {
	fanout *mq.Fanout
	hub    *ws.Hub
	uv     *uv.Service
	store  Store
}

func New(fanout *mq.Fanout, hub *ws.Hub, u *uv.Service, store Store) *Service {
	if store == nil {
		store = &MemoryStore{}
	}
	return &Service{fanout: fanout, hub: hub, uv: u, store: store}
}

func (s *Service) Publish(ctx context.Context, c Comment) error {
	if c.DanmakuID == "" || c.RoomID == "" || c.Text == "" {
		return errors.New("invalid danmaku")
	}
	payload, _ := json.Marshal(c)
	return s.fanout.SendDanmaku(ctx, mq.Message{Key: c.DanmakuID, Payload: payload})
}

func (s *Service) HandleMQ(ctx context.Context, msg mq.Message) error {
	var c Comment
	if err := json.Unmarshal(msg.Payload, &c); err != nil {
		return err
	}
	if err := s.store.Save(ctx, c); err != nil {
		return err
	}
	if s.uv != nil && c.UserID != "" {
		_ = s.uv.Hit(ctx, c.RoomID, c.UserID)
	}
	s.hub.Publish(c.RoomID, "danmaku", c)
	return nil
}
