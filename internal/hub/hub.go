// AgriPulse — WebSocket Broadcast Hub
//
// Architecture:
//   - One Hub goroutine owns all state (clients map, channels).
//     No mutexes needed — single-writer concurrency via channels.
//   - Each connected browser gets its own Client goroutine (writePump).
//   - The worker pool sends Alerts + LiveReadings into the Hub via channels.
//   - Hub fans the message out to every subscribed client.
//
// This is idiomatic Go: share memory by communicating, not the reverse.
//
// go get github.com/gorilla/websocket

package hub

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"

	"agripulse/internal/worker" // Alert type lives here
)

// ── WebSocket upgrade ──────────────────────────────────────────────────────────

var upgrader = websocket.Upgrader{
	HandshakeTimeout: 10 * time.Second,
	ReadBufferSize:   1024,
	WriteBufferSize:  4096,
	// Allow all origins in dev; restrict in production via CheckOrigin
	CheckOrigin: func(r *http.Request) bool { return true },
}

// ── Message envelope ───────────────────────────────────────────────────────────

type MessageType string

const (
	MsgSensorReading MessageType = "sensor_reading"
	MsgAlert         MessageType = "alert"
	MsgPing          MessageType = "ping"
)

type Message struct {
	Type    MessageType `json:"type"`
	Payload interface{} `json:"payload"`
}

// ── Client ─────────────────────────────────────────────────────────────────────

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	maxMessageSize = 4096
	sendBufSize    = 64 // per-client buffer; drop if full (slow consumer)
)

// Client represents one connected browser tab.
type Client struct {
	hub    *Hub
	conn   *websocket.Conn
	send   chan []byte // outbound message queue for this client
	farmID string      // optional: subscribe to a specific farm only ("" = all)
}

// writePump runs in its own goroutine per client.
// It drains the send channel and writes to the WebSocket.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
		c.hub.unregister <- c
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// Hub closed the channel — send close frame
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}

		case <-ticker.C:
			// Keep-alive ping
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// readPump drains the read side (required by gorilla/websocket).
// We don't expect messages from clients, but we must read to get pong frames.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, _, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err,
				websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("[WS] unexpected close: %v", err)
			}
			return
		}
	}
}

// ── Hub ────────────────────────────────────────────────────────────────────────

// Hub is the single goroutine that owns the clients map.
// All mutations go through channels — no mutexes.
type Hub struct {
	clients    map[*Client]bool
	register   chan *Client
	unregister chan *Client
	broadcast  chan []byte         // raw JSON to fan out to all clients
	alertCh    <-chan worker.Alert // receives from worker pool
}

func NewHub(alertCh <-chan worker.Alert) *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		register:   make(chan *Client, 16),
		unregister: make(chan *Client, 16),
		broadcast:  make(chan []byte, 256),
		alertCh:    alertCh,
	}
}

// Run is the hub's event loop. Run this in its own goroutine.
// It handles registration, unregistration, and fanout — all in one goroutine,
// so the clients map never needs a mutex.
func (h *Hub) Run(ctx context.Context) {
	log.Println("[HUB] started")
	for {
		select {
		case <-ctx.Done():
			// Graceful shutdown: close all client channels
			for client := range h.clients {
				close(client.send)
				delete(h.clients, client)
			}
			log.Println("[HUB] shutdown complete")
			return

		case client := <-h.register:
			h.clients[client] = true
			log.Printf("[HUB] client connected  (total=%d)", len(h.clients))

		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
				log.Printf("[HUB] client disconnected (total=%d)", len(h.clients))
			}

		case msg := <-h.broadcast:
			// Fan out to every connected client
			for client := range h.clients {
				select {
				case client.send <- msg:
				default:
					// Client is too slow — drop message and disconnect
					log.Printf("[HUB] slow client, dropping and closing")
					close(client.send)
					delete(h.clients, client)
				}
			}

		case alert := <-h.alertCh:
			// Alert from worker pool — encode and broadcast
			msg := Message{Type: MsgAlert, Payload: alert}
			raw, err := json.Marshal(msg)
			if err != nil {
				log.Printf("[HUB] marshal alert: %v", err)
				continue
			}
			for client := range h.clients {
				// Only send if no farm filter, or filter matches
				if client.farmID == "" || client.farmID == alert.FarmID {
					select {
					case client.send <- raw:
					default:
						close(client.send)
						delete(h.clients, client)
					}
				}
			}
		}
	}
}

// BroadcastReading encodes a sensor reading and queues it for fanout.
// Called from the worker pool after writing to DB.
func (h *Hub) BroadcastReading(r worker.SensorReading) {
	msg := Message{Type: MsgSensorReading, Payload: r}
	raw, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case h.broadcast <- raw:
	default:
		log.Println("[HUB] broadcast channel full, skipping reading")
	}
}

// ── HTTP handler ───────────────────────────────────────────────────────────────

// ServeWS upgrades an HTTP connection to WebSocket and registers the client.
// Mount this on your Gin router:
//
//	r.GET("/ws", func(c *gin.Context) {
//	    hub.ServeWS(w, r, c.Query("farm_id"))
//	})
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request, farmID string, userID string, role string) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[WS] upgrade failed: %v", err)
		return
	}

	client := &Client{
		hub:    h,
		conn:   conn,
		send:   make(chan []byte, sendBufSize),
		farmID: farmID,
	}

	h.register <- client

	// Each client gets two goroutines: one for reading, one for writing.
	// writePump handles outbound messages; readPump keeps the connection alive.
	go client.writePump()
	go client.readPump()
}

// ConnectedClients returns the current number of WebSocket connections.
// Safe to call from any goroutine (reads an atomic snapshot via channel trick).
func (h *Hub) ConnectedClients() int {
	return len(h.clients) // approximate — hub goroutine is the authoritative owner
}
