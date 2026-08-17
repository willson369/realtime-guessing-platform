package ranking

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

// Mutation is an append-only ranking write used to rebuild ZSets after Redis failover.
type Mutation struct {
	Kind     string  `json:"kind"` // power | odds
	MatchID  string  `json:"matchId"`
	Member   string  `json:"member"`
	Score    float64 `json:"score"`
	Incr     bool    `json:"incr"`
	Sequence int64   `json:"seq"`
}

// Journal is the source of truth for ranking mutations. Redis ZSet is the serving copy.
type Journal interface {
	Append(m Mutation) Mutation
	Replay() []Mutation
	Checksum() string
}

// MemoryJournal stores mutations in process for recovery after Redis switch/loss.
type MemoryJournal struct {
	mu  sync.Mutex
	log []Mutation
	seq int64
}

func (j *MemoryJournal) Append(m Mutation) Mutation {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.seq++
	m.Sequence = j.seq
	j.log = append(j.log, m)
	return m
}

func (j *MemoryJournal) Replay() []Mutation {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]Mutation, len(j.log))
	copy(out, j.log)
	return out
}

func (j *MemoryJournal) Checksum() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	h := sha256.New()
	for _, m := range j.log {
		b, _ := json.Marshal(m)
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))
}

type Entry struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
	Rank   int64   `json:"rank"`
}

type Store struct {
	rdb     redis.Cmdable
	journal Journal
}

func NewStore(rdb redis.Cmdable, journal Journal) *Store {
	if journal == nil {
		journal = &MemoryJournal{}
	}
	return &Store{rdb: rdb, journal: journal}
}

func powerKey(matchID string) string { return "rank:power:" + matchID }
func oddsKey(matchID string) string  { return "rank:odds:" + matchID }

func (s *Store) SetPower(ctx context.Context, matchID, userID string, score float64) error {
	s.journal.Append(Mutation{Kind: "power", MatchID: matchID, Member: userID, Score: score, Incr: false})
	return s.rdb.ZAdd(ctx, powerKey(matchID), redis.Z{Score: score, Member: userID}).Err()
}

func (s *Store) IncrOddsPool(ctx context.Context, matchID, optionID string, amount float64) error {
	s.journal.Append(Mutation{Kind: "odds", MatchID: matchID, Member: optionID, Score: amount, Incr: true})
	return s.rdb.ZIncrBy(ctx, oddsKey(matchID), amount, optionID).Err()
}

func (s *Store) TopPower(ctx context.Context, matchID string, n int64) ([]Entry, error) {
	return s.top(ctx, powerKey(matchID), n)
}

func (s *Store) TopOdds(ctx context.Context, matchID string, n int64) ([]Entry, error) {
	return s.top(ctx, oddsKey(matchID), n)
}

func (s *Store) top(ctx context.Context, key string, n int64) ([]Entry, error) {
	zs, err := s.rdb.ZRevRangeWithScores(ctx, key, 0, n-1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Entry, 0, len(zs))
	for i, z := range zs {
		member, _ := z.Member.(string)
		out = append(out, Entry{Member: member, Score: z.Score, Rank: int64(i + 1)})
	}
	return out, nil
}

func (s *Store) Fingerprint(ctx context.Context, matchID string) (string, error) {
	power, err := s.rdb.ZRevRangeWithScores(ctx, powerKey(matchID), 0, -1).Result()
	if err != nil {
		return "", err
	}
	odds, err := s.rdb.ZRevRangeWithScores(ctx, oddsKey(matchID), 0, -1).Result()
	if err != nil {
		return "", err
	}
	type row struct {
		K string
		M string
		S string
	}
	rows := make([]row, 0, len(power)+len(odds))
	for _, z := range power {
		m, _ := z.Member.(string)
		rows = append(rows, row{K: "power", M: m, S: strconv.FormatFloat(z.Score, 'f', 6, 64)})
	}
	for _, z := range odds {
		m, _ := z.Member.(string)
		rows = append(rows, row{K: "odds", M: m, S: strconv.FormatFloat(z.Score, 'f', 6, 64)})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].K != rows[j].K {
			return rows[i].K < rows[j].K
		}
		return rows[i].M < rows[j].M
	})
	h := sha256.New()
	for _, r := range rows {
		fmt.Fprintf(h, "%s|%s|%s\n", r.K, r.M, r.S)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// RecoverAfterFailover rebuilds Redis ZSets from the journal after a Redis crash/switch.
// This restores ranking consistency even if the new node lost unsynced writes.
func (s *Store) RecoverAfterFailover(ctx context.Context) error {
	matches := map[string]struct{}{}
	for _, m := range s.journal.Replay() {
		matches[m.MatchID] = struct{}{}
	}
	for id := range matches {
		if err := s.RebuildMatch(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// RebuildMatch drops a match ranking and replays only that match from the journal.
func (s *Store) RebuildMatch(ctx context.Context, matchID string) error {
	if err := s.rdb.Del(ctx, powerKey(matchID), oddsKey(matchID)).Err(); err != nil {
		return err
	}
	for _, m := range s.journal.Replay() {
		if m.MatchID != matchID {
			continue
		}
		switch m.Kind {
		case "power":
			if err := s.rdb.ZAdd(ctx, powerKey(matchID), redis.Z{Score: m.Score, Member: m.Member}).Err(); err != nil {
				return err
			}
		case "odds":
			if m.Incr {
				if err := s.rdb.ZIncrBy(ctx, oddsKey(matchID), m.Score, m.Member).Err(); err != nil {
					return err
				}
			} else if err := s.rdb.ZAdd(ctx, oddsKey(matchID), redis.Z{Score: m.Score, Member: m.Member}).Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) JournalChecksum() string { return s.journal.Checksum() }
