package mq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIdempotentProducerDoesNotDuplicateOnRetry(t *testing.T) {
	b := NewBroker(2)
	p := NewProducer(b, "prod-1", ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	msg := Message{Topic: TopicBets, Key: "bet-1", Payload: []byte(`{"betId":"bet-1"}`)}
	require.NoError(t, p.Send(context.Background(), msg))
	require.NoError(t, p.RetryLast(context.Background(), msg)) // dropped ACK, same producer seq
	require.Len(t, b.Messages(TopicBets), 1)
	require.Equal(t, int64(1), b.Stats().Duplicates)

	// A new Send is a new sequence (two business records). C2 must still collapse them.
	require.NoError(t, p.Send(context.Background(), msg))
	require.Len(t, b.Messages(TopicBets), 2)
}

func TestAcksAllRequiresISR(t *testing.T) {
	b := NewBroker(0)
	b.SetISR(0)
	p := NewProducer(b, "prod-1", ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	err := p.Send(context.Background(), Message{Topic: TopicBets, Key: "bet-2", Payload: []byte("x")})
	require.ErrorIs(t, err, ErrNotEnoughReplicas)
	require.Empty(t, b.Messages(TopicBets))

	b.SetISR(1)
	require.NoError(t, p.Send(context.Background(), Message{Topic: TopicBets, Key: "bet-2", Payload: []byte("x")}))
	require.Len(t, b.Messages(TopicBets), 1)
}

func TestConsumerCommitAfterSuccessAtLeastOnce(t *testing.T) {
	b := NewBroker(1)
	p := NewProducer(b, "p", ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	require.NoError(t, p.Send(context.Background(), Message{Topic: TopicDanmaku, Key: "d1", Payload: []byte("hi")}))

	var hits atomic.Int32
	idem := NewMemoryIdempotency()
	c := NewConsumer(b, TopicDanmaku, func(ctx context.Context, msg Message) error {
		hits.Add(1)
		return nil
	}, idem, p)

	ok, err := c.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), hits.Load())
	require.Empty(t, b.Uncommitted(TopicDanmaku))

	dup := NewProducer(b, "p2", ProducerConfig{AcksAll: true, Idempotent: false, ISRMin: 1})
	require.NoError(t, dup.Send(context.Background(), Message{Topic: TopicDanmaku, Key: "d1", Payload: []byte("hi")}))
	ok, err = c.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), hits.Load()) // C2: handler not re-executed
}

func TestHandlerFailureGoesToDLQAndCanReplay(t *testing.T) {
	b := NewBroker(1)
	p := NewProducer(b, "p", ProducerConfig{AcksAll: true, Idempotent: true, ISRMin: 1})
	require.NoError(t, p.Send(context.Background(), Message{Topic: TopicBets, Key: "bet-bad", Payload: []byte("nope")}))

	idem := NewMemoryIdempotency()
	var shouldFail atomic.Bool
	shouldFail.Store(true)
	handler := func(ctx context.Context, msg Message) error {
		if shouldFail.Load() {
			return errors.New("db down")
		}
		return nil
	}
	c := NewConsumer(b, TopicBets, handler, idem, p, WithMaxRetry(1))

	ok, err := c.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, b.Messages(TopicDLQ), 1)
	require.Empty(t, b.Uncommitted(TopicBets), "C4 isolates the partition by committing after DLQ")
	require.Equal(t, "bets", b.Messages(TopicDLQ)[0].Headers["src-topic"])

	shouldFail.Store(false)
	n, err := b.ReplayDLQ(context.Background(), p)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	ok, err = c.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, b.Uncommitted(TopicBets))
}

func TestCrashBeforeCommitRedeliversThenIdempotencyHolds(t *testing.T) {
	b := NewBroker(1)
	p := NewProducer(b, "p", ProducerConfig{AcksAll: true, Idempotent: false, ISRMin: 1})
	require.NoError(t, p.Send(context.Background(), Message{Topic: TopicBets, Key: "bet-9", Payload: []byte("x")}))

	idem := NewMemoryIdempotency()
	var hits atomic.Int32
	c := NewConsumer(b, TopicBets, func(ctx context.Context, msg Message) error {
		hits.Add(1)
		return nil
	}, idem, p, WithCommitDisabled())

	ok, err := c.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), hits.Load())
	require.NotEmpty(t, b.Uncommitted(TopicBets), "C1: offset stays uncommitted until success+commit")

	c2 := NewConsumer(b, TopicBets, func(ctx context.Context, msg Message) error {
		hits.Add(1)
		return nil
	}, idem, p)
	ok, err = c2.PollOnce(context.Background())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), hits.Load(), "C2: Remember from first attempt suppresses duplicate business apply")
	require.Empty(t, b.Uncommitted(TopicBets))
}
