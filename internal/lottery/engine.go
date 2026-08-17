package lottery

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrNotFound        = errors.New("lottery activity not found")
	ErrAlreadyRevealed = errors.New("seed already revealed")
	ErrNotRevealed     = errors.New("seed not revealed yet")
	ErrCommitment      = errors.New("seed does not match published commitment")
	ErrBlacklisted     = errors.New("user or device is blacklisted")
	ErrRateLimited     = errors.New("draw rate limited")
	ErrSoldOut         = errors.New("prize sold out")
	ErrClosed          = errors.New("activity is closed")
)

// Engine implements fairness 1B (commit-reveal, reproducible) + S1 (Redis DECR)
// + S3 (user/device quotas + blacklist).
type Engine struct {
	rdb redis.Cmdable
}

func New(rdb redis.Cmdable) *Engine { return &Engine{rdb: rdb} }

type Activity struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Commitment  string    `json:"commitment"` // SHA-256(seed) published before start
	Seed        string    `json:"seed,omitempty"`
	Revealed    bool      `json:"revealed"`
	UserLimit   int64     `json:"userLimit"`
	DeviceLimit int64     `json:"deviceLimit"`
	CreatedAt   time.Time `json:"createdAt"`
}

type Prize struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Stock int64  `json:"stock"`
}

type Ticket struct {
	TicketID string `json:"ticketId"`
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}

type DrawResult struct {
	TicketID  string `json:"ticketId"`
	UserID    string `json:"userId"`
	Won       bool   `json:"won"`
	PrizeID   string `json:"prizeId,omitempty"`
	Score     uint64 `json:"score"`
	Duplicate bool   `json:"duplicate,omitempty"`
	StockLeft int64  `json:"stockLeft,omitempty"`
}

type Reconciliation struct {
	ActivityID string           `json:"activityId"`
	Prizes     []PrizeReconcile `json:"prizes"`
}

type PrizeReconcile struct {
	PrizeID      string `json:"prizeId"`
	RedisStock   int64  `json:"redisStock"`
	Awarded      int64  `json:"awarded"`
	InitialStock int64  `json:"initialStock"`
	Drift        int64  `json:"drift"` // awarded + redisStock - initial; 0 means consistent
}

func commitOf(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

func randomSeed() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func (e *Engine) Create(ctx context.Context, id, name string, userLimit, deviceLimit int64, prizes []Prize) (*Activity, error) {
	seed, err := randomSeed()
	if err != nil {
		return nil, err
	}
	act := &Activity{
		ID:          id,
		Name:        name,
		Commitment:  commitOf(seed),
		UserLimit:   userLimit,
		DeviceLimit: deviceLimit,
		CreatedAt:   time.Now().UTC(),
	}
	pipe := e.rdb.TxPipeline()
	pipe.HSet(ctx, actKey(id), map[string]any{
		"id":          act.ID,
		"name":        act.Name,
		"commitment":  act.Commitment,
		"seed":        seed, // kept secret until reveal; not returned in public APIs
		"revealed":    "0",
		"userLimit":   userLimit,
		"deviceLimit": deviceLimit,
	})
	for _, p := range prizes {
		pipe.HSet(ctx, prizeMetaKey(id), p.ID, p.Name)
		pipe.Set(ctx, stockKey(id, p.ID), p.Stock, 0)
		pipe.Set(ctx, initialStockKey(id, p.ID), p.Stock, 0)
		pipe.SAdd(ctx, prizeSetKey(id), p.ID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	return act, nil
}

func (e *Engine) PublicActivity(ctx context.Context, id string) (*Activity, error) {
	act, err := e.load(ctx, id)
	if err != nil {
		return nil, err
	}
	if !act.Revealed {
		act.Seed = ""
	}
	return act, nil
}

func (e *Engine) Reveal(ctx context.Context, id string) (*Activity, error) {
	act, err := e.load(ctx, id)
	if err != nil {
		return nil, err
	}
	if act.Revealed {
		return act, ErrAlreadyRevealed
	}
	if err := e.rdb.HSet(ctx, actKey(id), "revealed", "1").Err(); err != nil {
		return nil, err
	}
	act.Revealed = true
	return act, nil
}

// Draw applies S3 gates, then 1B HMAC score, then S1 DECR. Same ticketId is idempotent.
func (e *Engine) Draw(ctx context.Context, activityID, prizeID string, t Ticket) (*DrawResult, error) {
	act, err := e.load(ctx, activityID)
	if err != nil {
		return nil, err
	}
	if act.Revealed {
		return nil, ErrClosed
	}
	if t.TicketID == "" || t.UserID == "" || t.DeviceID == "" {
		return nil, fmt.Errorf("ticketId, userId and deviceId are required")
	}

	exists, err := e.rdb.Exists(ctx, drawKey(activityID, t.TicketID)).Result()
	if err != nil {
		return nil, err
	}
	if exists == 1 {
		return e.loadDraw(ctx, activityID, t.TicketID)
	}

	blocked, err := e.rdb.SIsMember(ctx, blacklistKey(activityID), t.UserID).Result()
	if err != nil {
		return nil, err
	}
	if blocked {
		return nil, ErrBlacklisted
	}
	blocked, err = e.rdb.SIsMember(ctx, blacklistKey(activityID), "dev:"+t.DeviceID).Result()
	if err != nil {
		return nil, err
	}
	if blocked {
		return nil, ErrBlacklisted
	}

	userN, err := e.rdb.Incr(ctx, userLimitKey(activityID, t.UserID)).Result()
	if err != nil {
		return nil, err
	}
	if userN > act.UserLimit {
		_ = e.rdb.Decr(ctx, userLimitKey(activityID, t.UserID)).Err()
		return nil, ErrRateLimited
	}
	devN, err := e.rdb.Incr(ctx, deviceLimitKey(activityID, t.DeviceID)).Result()
	if err != nil {
		return nil, err
	}
	if devN > act.DeviceLimit {
		_ = e.rdb.Decr(ctx, deviceLimitKey(activityID, t.DeviceID)).Err()
		_ = e.rdb.Decr(ctx, userLimitKey(activityID, t.UserID)).Err()
		return nil, ErrRateLimited
	}

	score := TicketScore(act.Seed, activityID, t.TicketID, t.UserID)
	won := score%1000 < 200 // 20% win chance, fully determined by seed+ticket
	res := &DrawResult{TicketID: t.TicketID, UserID: t.UserID, Score: score, PrizeID: prizeID}

	if won {
		left, err := e.rdb.Decr(ctx, stockKey(activityID, prizeID)).Result()
		if err != nil {
			return nil, err
		}
		if left < 0 {
			_ = e.rdb.Incr(ctx, stockKey(activityID, prizeID)).Err()
			res.Won = false
			res.PrizeID = ""
			// treat as miss due to S1 stock exhaustion; still record the ticket
		} else {
			res.Won = true
			res.StockLeft = left
			_ = e.rdb.Incr(ctx, awardedKey(activityID, prizeID)).Err()
		}
	}

	if err := e.saveDraw(ctx, activityID, res); err != nil {
		return nil, err
	}
	return res, nil
}

func (e *Engine) Blacklist(ctx context.Context, activityID, subject string) error {
	return e.rdb.SAdd(ctx, blacklistKey(activityID), subject).Err()
}

// Recompute verifies 1B: published commitment matches seed, and winners match HMAC scores.
func (e *Engine) Recompute(ctx context.Context, activityID string, tickets []Ticket, prizeID string) ([]DrawResult, error) {
	act, err := e.load(ctx, activityID)
	if err != nil {
		return nil, err
	}
	if !act.Revealed {
		return nil, ErrNotRevealed
	}
	if commitOf(act.Seed) != act.Commitment {
		return nil, ErrCommitment
	}
	out := make([]DrawResult, 0, len(tickets))
	for _, t := range tickets {
		score := TicketScore(act.Seed, activityID, t.TicketID, t.UserID)
		won := score%1000 < 200
		r := DrawResult{TicketID: t.TicketID, UserID: t.UserID, Score: score, Won: won}
		if won {
			r.PrizeID = prizeID
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TicketID < out[j].TicketID })
	return out, nil
}

// ReconcileInventory is the S1 post-hoc reconciliation hook: awarded + remaining vs initial stock.
func (e *Engine) ReconcileInventory(ctx context.Context, activityID string) (*Reconciliation, error) {
	ids, err := e.rdb.SMembers(ctx, prizeSetKey(activityID)).Result()
	if err != nil {
		return nil, err
	}
	rec := &Reconciliation{ActivityID: activityID}
	for _, pid := range ids {
		stock, err := e.rdb.Get(ctx, stockKey(activityID, pid)).Int64()
		if err != nil && err != redis.Nil {
			return nil, err
		}
		if stock < 0 {
			stock = 0
		}
		awarded, _ := e.rdb.Get(ctx, awardedKey(activityID, pid)).Int64()
		initial, _ := e.rdb.Get(ctx, initialStockKey(activityID, pid)).Int64()
		rec.Prizes = append(rec.Prizes, PrizeReconcile{
			PrizeID:      pid,
			RedisStock:   stock,
			Awarded:      awarded,
			InitialStock: initial,
			Drift:        awarded + stock - initial,
		})
	}
	return rec, nil
}

// TicketScore is the public, reproducible RNG: HMAC-SHA256(seed, activity|ticket|user).
func TicketScore(seed, activityID, ticketID, userID string) uint64 {
	mac := hmac.New(sha256.New, []byte(seed))
	mac.Write([]byte(activityID))
	mac.Write([]byte("|"))
	mac.Write([]byte(ticketID))
	mac.Write([]byte("|"))
	mac.Write([]byte(userID))
	sum := mac.Sum(nil)
	return binary.BigEndian.Uint64(sum[:8])
}

func (e *Engine) load(ctx context.Context, id string) (*Activity, error) {
	m, err := e.rdb.HGetAll(ctx, actKey(id)).Result()
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, ErrNotFound
	}
	act := &Activity{
		ID:         m["id"],
		Name:       m["name"],
		Commitment: m["commitment"],
		Seed:       m["seed"],
		Revealed:   m["revealed"] == "1",
	}
	fmt.Sscan(m["userLimit"], &act.UserLimit)
	fmt.Sscan(m["deviceLimit"], &act.DeviceLimit)
	return act, nil
}

func (e *Engine) saveDraw(ctx context.Context, activityID string, r *DrawResult) error {
	won := "0"
	if r.Won {
		won = "1"
	}
	return e.rdb.HSet(ctx, drawKey(activityID, r.TicketID), map[string]any{
		"ticketId": r.TicketID,
		"userId":   r.UserID,
		"won":      won,
		"prizeId":  r.PrizeID,
		"score":    r.Score,
	}).Err()
}

func (e *Engine) loadDraw(ctx context.Context, activityID, ticketID string) (*DrawResult, error) {
	m, err := e.rdb.HGetAll(ctx, drawKey(activityID, ticketID)).Result()
	if err != nil {
		return nil, err
	}
	r := &DrawResult{TicketID: m["ticketId"], UserID: m["userId"], PrizeID: m["prizeId"], Duplicate: true}
	r.Won = m["won"] == "1"
	fmt.Sscan(m["score"], &r.Score)
	return r, nil
}

func actKey(id string) string           { return "lottery:act:" + id }
func prizeSetKey(id string) string      { return "lottery:prizes:" + id }
func prizeMetaKey(id string) string     { return "lottery:prize-meta:" + id }
func stockKey(act, prize string) string { return "lottery:stock:" + act + ":" + prize }
func initialStockKey(act, prize string) string {
	return "lottery:stock-init:" + act + ":" + prize
}
func awardedKey(act, prize string) string   { return "lottery:awarded:" + act + ":" + prize }
func userLimitKey(act, user string) string  { return "lottery:limit:user:" + act + ":" + user }
func deviceLimitKey(act, dev string) string { return "lottery:limit:dev:" + act + ":" + dev }
func blacklistKey(act string) string        { return "lottery:blacklist:" + act }
func drawKey(act, ticket string) string     { return "lottery:draw:" + act + ":" + ticket }
