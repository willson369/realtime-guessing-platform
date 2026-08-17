package betting

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/willson369/realtime-guessing-platform/internal/gateway"
	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/ranking"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

type Odds struct {
	MatchID string             `json:"matchId"`
	Options map[string]float64 `json:"options"`
	Source  string             `json:"source"` // live | static
	Breaker string             `json:"breaker,omitempty"`
}

type Bet struct {
	BetID    string  `json:"betId"`
	MatchID  string  `json:"matchId"`
	UserID   string  `json:"userId"`
	OptionID string  `json:"optionId"`
	Amount   float64 `json:"amount"`
}

type Service struct {
	rank    *ranking.Store
	fanout  *mq.Fanout
	hub     *ws.Hub
	breaker *gateway.Breaker
	limiter *gateway.Limiter
	static  map[string]Odds
}

func New(rank *ranking.Store, fanout *mq.Fanout, hub *ws.Hub, limiter *gateway.Limiter, breaker *gateway.Breaker) *Service {
	return &Service{
		rank:    rank,
		fanout:  fanout,
		hub:     hub,
		limiter: limiter,
		breaker: breaker,
		static: map[string]Odds{
			"default": {MatchID: "default", Options: map[string]float64{"home": 1.85, "away": 1.95, "draw": 3.20}, Source: "static"},
		},
	}
}

func (s *Service) SetStatic(matchID string, o Odds) {
	o.Source = "static"
	s.static[matchID] = o
}

func (s *Service) Place(ctx context.Context, bet Bet) error {
	if bet.BetID == "" || bet.MatchID == "" || bet.UserID == "" || bet.Amount <= 0 {
		return errors.New("invalid bet")
	}
	if !s.limiter.Allow(bet.UserID) {
		return ErrRateLimited
	}
	payload, _ := json.Marshal(bet)
	if err := s.fanout.SendBet(ctx, mq.Message{Key: bet.BetID, Payload: payload}); err != nil {
		return err
	}
	return nil
}

func (s *Service) ApplyBet(ctx context.Context, bet Bet) error {
	if err := s.rank.IncrOddsPool(ctx, bet.MatchID, bet.OptionID, bet.Amount); err != nil {
		return err
	}
	odds, _ := s.LiveOdds(ctx, bet.MatchID)
	s.hub.Publish(bet.MatchID, "odds", odds)
	return nil
}

func (s *Service) LiveOdds(ctx context.Context, matchID string) (Odds, error) {
	top, err := s.rank.TopOdds(ctx, matchID, 16)
	if err != nil {
		return Odds{}, err
	}
	if len(top) == 0 {
		return Odds{}, errors.New("no live pool")
	}
	var sum float64
	opts := map[string]float64{}
	for _, e := range top {
		sum += e.Score
		opts[e.Member] = e.Score
	}
	// implied decimal odds from pool share
	out := map[string]float64{}
	for k, v := range opts {
		if v <= 0 || sum <= 0 {
			out[k] = 1
			continue
		}
		out[k] = round2(sum / v)
	}
	return Odds{MatchID: matchID, Options: out, Source: "live"}, nil
}

func (s *Service) Odds(ctx context.Context, matchID string) Odds {
	var live Odds
	err := s.breaker.Execute(func() error {
		o, e := s.LiveOdds(ctx, matchID)
		if e != nil {
			return e
		}
		live = o
		return nil
	})
	if err != nil {
		st := s.static[matchID]
		if st.Options == nil {
			st = s.static["default"]
		}
		st.MatchID = matchID
		st.Source = "static"
		st.Breaker = s.breaker.State().String()
		return st
	}
	return live
}

func (s *Service) HandleMQ(ctx context.Context, msg mq.Message) error {
	var bet Bet
	if err := json.Unmarshal(msg.Payload, &bet); err != nil {
		return err
	}
	return s.ApplyBet(ctx, bet)
}

var ErrRateLimited = errors.New("betting qps limited")

func round2(v float64) float64 {
	return float64(int(v*100+0.5)) / 100
}
