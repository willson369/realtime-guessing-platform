package ws

import (
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const replayLimit = 1024

type Event struct {
	ID     int64           `json:"id"`
	Type   string          `json:"type"`
	RoomID string          `json:"roomId"`
	TS     int64           `json:"ts"`
	Data   json.RawMessage `json:"data"`
}

type Hub struct {
	mu    sync.RWMutex
	rooms map[string]*Room
}

type Room struct {
	mu      sync.Mutex
	seq     atomic.Int64
	buf     []Event // ring of recent events for reconnect replay
	clients map[*Client]struct{}
}

type Client struct {
	hub    *Hub
	roomID string
	conn   *websocket.Conn
	send   chan Event
	lastID int64
}

func NewHub() *Hub {
	return &Hub{rooms: map[string]*Room{}}
}

func (h *Hub) room(id string) *Room {
	h.mu.Lock()
	defer h.mu.Unlock()
	r, ok := h.rooms[id]
	if !ok {
		r = &Room{clients: map[*Client]struct{}{}, buf: make([]Event, 0, replayLimit)}
		h.rooms[id] = r
	}
	return r
}

func (h *Hub) Publish(roomID, typ string, data any) Event {
	raw, _ := json.Marshal(data)
	r := h.room(roomID)
	ev := Event{
		ID:     r.seq.Add(1),
		Type:   typ,
		RoomID: roomID,
		TS:     time.Now().UnixMilli(),
		Data:   raw,
	}
	r.mu.Lock()
	r.buf = append(r.buf, ev)
	if len(r.buf) > replayLimit {
		r.buf = r.buf[len(r.buf)-replayLimit:]
	}
	clients := make([]*Client, 0, len(r.clients))
	for c := range r.clients {
		clients = append(clients, c)
	}
	r.mu.Unlock()
	for _, c := range clients {
		select {
		case c.send <- ev:
		default:
			// slow consumer: drop live frame; reconnect replay still has the buffer
		}
	}
	return ev
}

func (h *Hub) Replay(roomID string, lastEventID int64) []Event {
	r := h.room(roomID)
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Event, 0)
	for _, ev := range r.buf {
		if ev.ID > lastEventID {
			out = append(out, ev)
		}
	}
	return out
}

func (h *Hub) LastID(roomID string) int64 {
	return h.room(roomID).seq.Load()
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	roomID := r.URL.Query().Get("roomId")
	if roomID == "" {
		http.Error(w, "roomId required", http.StatusBadRequest)
		return
	}
	var lastID int64
	if s := r.URL.Query().Get("lastEventId"); s != "" {
		for _, c := range s {
			if c < '0' || c > '9' {
				lastID = 0
				break
			}
		}
		_, _ = parseInt(s, &lastID)
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &Client{
		hub:    h,
		roomID: roomID,
		conn:   conn,
		send:   make(chan Event, 64),
		lastID: lastID,
	}
	room := h.room(roomID)
	room.mu.Lock()
	room.clients[c] = struct{}{}
	room.mu.Unlock()

	missed := h.Replay(roomID, lastID)
	go c.writeLoop(missed)
	go c.readLoop()
}

func (c *Client) writeLoop(replay []Event) {
	defer func() {
		c.conn.Close()
		room := c.hub.room(c.roomID)
		room.mu.Lock()
		delete(room.clients, c)
		room.mu.Unlock()
	}()
	gap := false
	if c.lastID > 0 {
		if len(replay) == 0 && c.lastID < c.hub.LastID(c.roomID) {
			gap = true
		} else if len(replay) > 0 && replay[0].ID > c.lastID+1 {
			gap = true
		}
	}
	hello, _ := json.Marshal(map[string]any{
		"type":        "hello",
		"roomId":      c.roomID,
		"lastEventId": c.hub.LastID(c.roomID),
		"replay":      len(replay),
		"gap":         gap,
	})
	_ = c.conn.WriteMessage(websocket.TextMessage, hello)
	for _, ev := range replay {
		b, _ := json.Marshal(ev)
		if err := c.conn.WriteMessage(websocket.TextMessage, b); err != nil {
			return
		}
	}
	for ev := range c.send {
		b, _ := json.Marshal(ev)
		if err := c.conn.WriteMessage(websocket.TextMessage, b); err != nil {
			return
		}
	}
}

func (c *Client) readLoop() {
	defer close(c.send)
	c.conn.SetReadLimit(4096)
	_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})
	for {
		if _, _, err := c.conn.ReadMessage(); err != nil {
			return
		}
	}
}

func parseInt(s string, out *int64) (int, error) {
	var n int64
	for _, c := range s {
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int64(c-'0')
	}
	*out = n
	return 0, nil
}
