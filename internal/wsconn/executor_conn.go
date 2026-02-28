package wsconn

import (
	"time"

	"github.com/gorilla/websocket"
)

// ExecutorConn wraps a single WebSocket connection to an executor. It runs
// two goroutines: writePump serializes all outbound messages and pings,
// readPump dispatches inbound messages to the hub.
type ExecutorConn struct {
	hub            *ExecutorHub
	ws             *websocket.Conn
	executorID     string
	tags           []string
	maxConc        int
	inflight       int
	isDraining     bool
	lastCapacityAt time.Time // Last time capacity was reported via hint ack
	sendCh         chan []byte
	closeCh        chan struct{}
}

// writeDeadline is the time allowed to write a message to the peer.
const writeDeadline = 10 * time.Second

// writePump runs in its own goroutine. It reads from sendCh and writes to
// the WebSocket connection. It also sends periodic ping messages. The goroutine
// exits when sendCh is closed or a write error occurs.
func (ec *ExecutorConn) writePump() {
	ticker := time.NewTicker(ec.hub.config.PingInterval)
	defer func() {
		ticker.Stop()
		ec.ws.Close()
	}()
	for {
		select {
		case msg, ok := <-ec.sendCh:
			ec.ws.SetWriteDeadline(time.Now().Add(writeDeadline))
			if !ok {
				// sendCh closed by hub.
				ec.ws.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := ec.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			ec.ws.SetWriteDeadline(time.Now().Add(writeDeadline))
			if err := ec.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-ec.closeCh:
			return
		}
	}
}

// readPump runs in its own goroutine. It reads messages from the WebSocket
// connection and routes them to the hub goroutine via the requests channel.
// The goroutine exits on any read error (including normal close), at which
// point it sends the conn to the hub's unregister channel.
func (ec *ExecutorConn) readPump() {
	defer func() {
		ec.hub.unregister <- ec
		ec.ws.Close()
	}()
	ec.ws.SetReadLimit(ec.hub.config.MaxMessageSize)
	ec.ws.SetReadDeadline(time.Now().Add(ec.hub.config.PongTimeout))
	ec.ws.SetPongHandler(func(string) error {
		ec.ws.SetReadDeadline(time.Now().Add(ec.hub.config.PongTimeout))
		return nil
	})
	for {
		_, message, err := ec.ws.ReadMessage()
		if err != nil {
			return
		}
		req := hubRequest{
			reqType: reqProcessMessage,
			conn:    ec,
			msgData: message,
			doneCh:  make(chan struct{}),
		}
		select {
		case ec.hub.requests <- req:
			<-req.doneCh
		case <-ec.hub.done:
			return
		}
	}
}

// matchesTags returns true if the executor's tags contain all required tags.
// If required is empty, always matches.
func (ec *ExecutorConn) matchesTags(required []string) bool {
	if len(required) == 0 {
		return true
	}
	tagSet := make(map[string]struct{}, len(ec.tags))
	for _, t := range ec.tags {
		tagSet[t] = struct{}{}
	}
	for _, r := range required {
		if _, ok := tagSet[r]; !ok {
			return false
		}
	}
	return true
}
