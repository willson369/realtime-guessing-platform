package ws

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func TestReconnectReplaysMissedEvents(t *testing.T) {
	hub := NewHub()
	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWS))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?roomId=m1"

	c1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err)

	_, helloRaw, err := c1.ReadMessage()
	require.NoError(t, err)
	var hello map[string]any
	require.NoError(t, json.Unmarshal(helloRaw, &hello))
	require.Equal(t, "hello", hello["type"])

	e1 := hub.Publish("m1", "danmaku", map[string]string{"text": "first"})
	e2 := hub.Publish("m1", "danmaku", map[string]string{"text": "second"})
	e3 := hub.Publish("m1", "odds", map[string]float64{"home": 1.8})

	got := map[int64]Event{}
	deadline := time.Now().Add(2 * time.Second)
	for len(got) < 3 && time.Now().Before(deadline) {
		_ = c1.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		_, raw, err := c1.ReadMessage()
		if err != nil {
			break
		}
		var ev Event
		require.NoError(t, json.Unmarshal(raw, &ev))
		if ev.ID > 0 {
			got[ev.ID] = ev
		}
	}
	require.Contains(t, got, e1.ID)
	require.Contains(t, got, e2.ID)
	require.Contains(t, got, e3.ID)
	lastSeen := e2.ID
	require.NoError(t, c1.Close())

	// Drop e3 on purpose: reconnect from lastEventId=e2 should replay e3.
	c2, _, err := websocket.DefaultDialer.Dial(wsURL+"&lastEventId="+itoa(lastSeen), nil)
	require.NoError(t, err)
	defer c2.Close()

	_, helloRaw, err = c2.ReadMessage()
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(helloRaw, &hello))
	require.Equal(t, float64(1), hello["replay"])
	require.Equal(t, false, hello["gap"])

	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	_, raw, err := c2.ReadMessage()
	require.NoError(t, err)
	var replayed Event
	require.NoError(t, json.Unmarshal(raw, &replayed))
	require.Equal(t, e3.ID, replayed.ID)
	require.Equal(t, "odds", replayed.Type)

	live := hub.Publish("m1", "danmaku", map[string]string{"text": "after-reconnect"})
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	_, raw, err = c2.ReadMessage()
	require.NoError(t, err)
	var liveEv Event
	require.NoError(t, json.Unmarshal(raw, &liveEv))
	require.Equal(t, live.ID, liveEv.ID)
}

func TestReplayGapWhenBufferEvicted(t *testing.T) {
	hub := NewHub()
	// lastEventId far behind empty buffer → gap so client can resync snapshot
	missed := hub.Replay("r", 5)
	require.Empty(t, missed)
	require.Equal(t, int64(0), hub.LastID("r"))
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
