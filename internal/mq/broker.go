package mq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	TopicDanmaku = "danmaku"
	TopicBets    = "bets"
	TopicDLQ     = "dlq"
)

var (
	ErrNotEnoughReplicas = errors.New("not enough in-sync replicas for acks=all")
	ErrHandlerFailed     = errors.New("handler failed")
)

type Message struct {
	Topic     string            `json:"topic"`
	Key       string            `json:"key"` // betId / danmakuId — C2 idempotency key
	Payload   []byte            `json:"payload"`
	Headers   map[string]string `json:"headers,omitempty"`
	Offset    int64             `json:"offset"`
	Attempts  int               `json:"attempts,omitempty"`
	LastError string            `json:"lastError,omitempty"`
}

type Handler func(ctx context.Context, msg Message) error

// ProducerConfig encodes P2 (acks=all / wait ISR) + P3 (idempotent producer).
type ProducerConfig struct {
	AcksAll    bool
	Idempotent bool
	ISRMin     int
}

type Producer interface {
	Send(ctx context.Context, msg Message) error
}

type Consumer interface {
	Run(ctx context.Context) error
}

type BrokerStats struct {
	Produced     int64
	Consumed     int64
	Committed    int64
	Duplicates   int64
	DLQ          int64
	Replayed     int64
	TopicLengths map[string]int
}

// Broker is an in-process Kafka stand-in used by the service (when KAFKA_ENABLED=false)
// and by unit tests. It models acks=all, producer idempotency, manual commit, and DLQ.
type Broker struct {
	mu        sync.Mutex
	topics    map[string]*partition
	isr       int
	produced  atomic.Int64
	consumed  atomic.Int64
	committed atomic.Int64
	dupes     atomic.Int64
	dlq       atomic.Int64
	replayed  atomic.Int64

	// producerIdempotency: producerID|key|seq -> offset
	prodSeen map[string]int64
}

type partition struct {
	messages []Message
	// committed offset is the next offset to read (high-water of committed)
	committed int64
}

func NewBroker(isr int) *Broker {
	if isr < 1 {
		isr = 1
	}
	b := &Broker{
		topics:   map[string]*partition{},
		isr:      isr,
		prodSeen: map[string]int64{},
	}
	for _, t := range []string{TopicDanmaku, TopicBets, TopicDLQ} {
		b.topics[t] = &partition{}
	}
	return b
}

func (b *Broker) topic(name string) *partition {
	p, ok := b.topics[name]
	if !ok {
		p = &partition{}
		b.topics[name] = p
	}
	return p
}

type MemoryProducer struct {
	broker     *Broker
	cfg        ProducerConfig
	producerID string
	seq        atomic.Int64
}

func NewProducer(broker *Broker, producerID string, cfg ProducerConfig) *MemoryProducer {
	if cfg.ISRMin == 0 {
		cfg.ISRMin = 1
	}
	return &MemoryProducer{broker: broker, producerID: producerID, cfg: cfg}
}

func (p *MemoryProducer) Send(ctx context.Context, msg Message) error {
	seq := p.seq.Add(1)
	return p.write(ctx, msg, seq)
}

// RetryLast simulates a dropped ACK: the client resends the same producer sequence (P3).
func (p *MemoryProducer) RetryLast(ctx context.Context, msg Message) error {
	seq := p.seq.Load()
	if seq == 0 {
		return p.Send(ctx, msg)
	}
	return p.write(ctx, msg, seq)
}

func (p *MemoryProducer) write(ctx context.Context, msg Message, seq int64) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if p.cfg.AcksAll && p.broker.isr < p.cfg.ISRMin {
		return ErrNotEnoughReplicas
	}
	return p.broker.append(msg, p.cfg.Idempotent, p.producerID, seq)
}

func (b *Broker) append(msg Message, idempotent bool, producerID string, seq int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if idempotent {
		seenKey := producerID + "|seq|" + itoa(seq)
		if off, ok := b.prodSeen[seenKey]; ok {
			b.dupes.Add(1)
			msg.Offset = off
			return nil
		}
		b.prodSeen[seenKey] = int64(len(b.topic(msg.Topic).messages))
	}
	p := b.topic(msg.Topic)
	msg.Offset = int64(len(p.messages))
	if msg.Headers == nil {
		msg.Headers = map[string]string{}
	}
	p.messages = append(p.messages, msg)
	b.produced.Add(1)
	return nil
}

type MemoryConsumer struct {
	broker     *Broker
	topic      string
	handler    Handler
	idem       IdempotencyStore
	dlq        Producer
	maxRetry   int
	commitFail bool // test hook: skip commit to simulate crash after process
}

type ConsumerOption func(*MemoryConsumer)

func WithMaxRetry(n int) ConsumerOption {
	return func(c *MemoryConsumer) { c.maxRetry = n }
}

func WithCommitDisabled() ConsumerOption {
	return func(c *MemoryConsumer) { c.commitFail = true }
}

func NewConsumer(broker *Broker, topic string, handler Handler, idem IdempotencyStore, dlq Producer, opts ...ConsumerOption) *MemoryConsumer {
	c := &MemoryConsumer{
		broker:   broker,
		topic:    topic,
		handler:  handler,
		idem:     idem,
		dlq:      dlq,
		maxRetry: 2,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// PollOnce implements C1 (commit after success), C2 (idempotency key), C4 (DLQ).
func (c *MemoryConsumer) PollOnce(ctx context.Context) (processed bool, err error) {
	msg, ok := c.broker.next(c.topic)
	if !ok {
		return false, nil
	}
	c.broker.consumed.Add(1)

	dup, err := c.idem.Seen(ctx, c.topic, msg.Key)
	if err != nil {
		return true, err
	}
	if dup {
		c.broker.dupes.Add(1)
		c.broker.commit(c.topic, msg.Offset)
		return true, nil
	}

	var handleErr error
	for attempt := 0; attempt <= c.maxRetry; attempt++ {
		handleErr = c.handler(ctx, msg)
		if handleErr == nil {
			break
		}
		msg.Attempts = attempt + 1
	}
	if handleErr != nil {
		msg.LastError = handleErr.Error()
		msg.Headers = map[string]string{
			"src-topic": c.topic,
			"src-key":   msg.Key,
		}
		dlqMsg := msg
		dlqMsg.Topic = TopicDLQ
		if c.dlq != nil {
			if err := c.dlq.Send(ctx, dlqMsg); err != nil {
				return true, err
			}
			c.broker.dlq.Add(1)
		}
		// C4: isolate — commit original offset so the partition is not blocked.
		if !c.commitFail {
			c.broker.commit(c.topic, msg.Offset)
		}
		return true, nil
	}

	if err := c.idem.Remember(ctx, c.topic, msg.Key); err != nil {
		return true, err
	}
	if !c.commitFail {
		c.broker.commit(c.topic, msg.Offset)
		c.broker.committed.Add(1)
	}
	return true, nil
}

func (c *MemoryConsumer) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			ok, err := c.PollOnce(ctx)
			if err != nil {
				return err
			}
			if !ok {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(20 * time.Millisecond):
				}
			}
		}
	}
}

func (b *Broker) next(topic string) (Message, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.topic(topic)
	if p.committed >= int64(len(p.messages)) {
		return Message{}, false
	}
	return p.messages[p.committed], true
}

func (b *Broker) commit(topic string, offset int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.topic(topic)
	if offset+1 > p.committed {
		p.committed = offset + 1
	}
}

func (b *Broker) Messages(topic string) []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.topic(topic)
	out := make([]Message, len(p.messages))
	copy(out, p.messages)
	return out
}

func (b *Broker) Uncommitted(topic string) []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.topic(topic)
	if p.committed >= int64(len(p.messages)) {
		return nil
	}
	out := make([]Message, len(p.messages)-int(p.committed))
	copy(out, p.messages[p.committed:])
	return out
}

func (b *Broker) SetISR(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.isr = n
}

func (b *Broker) Stats() BrokerStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	lengths := map[string]int{}
	for k, p := range b.topics {
		lengths[k] = len(p.messages)
	}
	return BrokerStats{
		Produced:     b.produced.Load(),
		Consumed:     b.consumed.Load(),
		Committed:    b.committed.Load(),
		Duplicates:   b.dupes.Load(),
		DLQ:          b.dlq.Load(),
		Replayed:     b.replayed.Load(),
		TopicLengths: lengths,
	}
}

// ReplayDLQ republishes DLQ payloads back to their source topic (C4).
func (b *Broker) ReplayDLQ(ctx context.Context, prod Producer) (int, error) {
	msgs := b.Messages(TopicDLQ)
	n := 0
	for _, m := range msgs {
		src := m.Headers["src-topic"]
		if src == "" {
			src = TopicBets
		}
		m.Topic = src
		m.Attempts = 0
		m.LastError = ""
		if err := prod.Send(ctx, m); err != nil {
			return n, err
		}
		b.replayed.Add(1)
		n++
	}
	return n, nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// IdempotencyStore is C2: business-key dedupe (betId / danmakuId).
type IdempotencyStore interface {
	Seen(ctx context.Context, topic, key string) (bool, error)
	Remember(ctx context.Context, topic, key string) error
}

type MemoryIdempotency struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func NewMemoryIdempotency() *MemoryIdempotency {
	return &MemoryIdempotency{seen: map[string]struct{}{}}
}

func (s *MemoryIdempotency) Seen(_ context.Context, topic, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.seen[topic+"|"+key]
	return ok, nil
}

func (s *MemoryIdempotency) Remember(_ context.Context, topic, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen[topic+"|"+key] = struct{}{}
	return nil
}
