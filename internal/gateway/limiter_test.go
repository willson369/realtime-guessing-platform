package gateway

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLimiterAllowsBurstThenRejects(t *testing.T) {
	l := NewLimiter(2)
	require.True(t, l.Allow("u1"))
	require.True(t, l.Allow("u1"))
	require.False(t, l.Allow("u1"))
	require.True(t, l.Allow("u2"), "keys are isolated")
}

func TestBreakerDegradesAfterFailures(t *testing.T) {
	br := NewBreaker(3, 50*time.Millisecond)
	boom := errors.New("redis down")
	for i := 0; i < 3; i++ {
		require.Equal(t, boom, br.Execute(func() error { return boom }))
	}
	require.Equal(t, Open, br.State())
	require.ErrorIs(t, br.Execute(func() error { return nil }), ErrOpen)

	time.Sleep(60 * time.Millisecond)
	require.NoError(t, br.Execute(func() error { return nil }))
	require.Equal(t, Closed, br.State())
}
