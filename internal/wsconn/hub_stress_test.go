//go:build stress

package wsconn

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// stressTestHub creates a hub, HTTP test server, and N connected executors.
// Returns the hub, connected websockets, and a cleanup function.
func stressTestHub(t *testing.T, numExecutors int, maxConc int) (*ExecutorHub, []*websocket.Conn, func()) {
	t.Helper()

	auth := NewStaticTokenValidator("stress-token")
	logger := slog.Default()
	hub := NewExecutorHub(testHubConfig(), auth, nil, logger)

	ctx, cancel := context.WithCancel(context.Background())
	go hub.Run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleUpgrade)
	server := httptest.NewServer(mux)

	conns := make([]*websocket.Conn, 0, numExecutors)
	for i := 0; i < numExecutors; i++ {
		wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
		header := http.Header{}
		header.Set("Authorization", "Bearer stress-token")
		ws, _, err := websocket.DefaultDialer.Dial(wsURL, header)
		if err != nil {
			t.Fatalf("dial executor %d: %v", i, err)
		}
		conns = append(conns, ws)

		// Register executor.
		execID := fmt.Sprintf("stress-exec-%d", i)
		sendRegister(t, ws, execID, nil, maxConc)
	}

	// Allow all registrations to be processed.
	time.Sleep(200 * time.Millisecond)

	cleanup := func() {
		for _, ws := range conns {
			ws.Close()
		}
		cancel()
		<-hub.done
		server.Close()
	}

	return hub, conns, cleanup
}

// drainWSMessages reads all pending messages from a websocket connection
// with a short timeout. Used to prevent executor send channels from filling.
func drainWSMessages(ws *websocket.Conn, timeout time.Duration) {
	ws.SetReadDeadline(time.Now().Add(timeout))
	for {
		_, _, err := ws.ReadMessage()
		if err != nil {
			break
		}
		ws.SetReadDeadline(time.Now().Add(timeout))
	}
	ws.SetReadDeadline(time.Time{})
}

func TestStress_ConcurrentDispatchHint(t *testing.T) {
	t.Parallel()

	const numExecutors = 5
	const numGoroutines = 50
	const hintsPerGoroutine = 100

	hub, conns, cleanup := stressTestHub(t, numExecutors, 10000)
	defer cleanup()

	// Start goroutines to drain messages from executors so sendCh does not fill.
	var drainWg sync.WaitGroup
	drainDone := make(chan struct{})
	for _, ws := range conns {
		drainWg.Add(1)
		go func(ws *websocket.Conn) {
			defer drainWg.Done()
			for {
				select {
				case <-drainDone:
					return
				default:
				}
				ws.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
				_, _, err := ws.ReadMessage()
				if err != nil {
					// Timeout or closed -- check if we should stop.
					select {
					case <-drainDone:
						return
					default:
						continue
					}
				}
			}
		}(ws)
	}

	var wg sync.WaitGroup
	var panicCount int
	var mu sync.Mutex

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicCount++
					mu.Unlock()
					t.Errorf("goroutine %d panicked: %v", goroutineID, r)
				}
			}()

			for i := 0; i < hintsPerGoroutine; i++ {
				hint := &HintMessage{
					HintID:        fmt.Sprintf("hint-%d-%d", goroutineID, i),
					JobID:         fmt.Sprintf("job-%d-%d", goroutineID, i),
					ScheduleID:    "sched-stress",
					ScheduledTime: "2026-02-25T10:00:00Z",
					TenantID:      "tenant-stress",
				}
				err := hub.DispatchHint(hint)
				// Accept nil, ErrNoExecutorAvailable, or ErrExecutorOverloaded.
				if err != nil && err != ErrNoExecutorAvailable && err != ErrExecutorOverloaded {
					t.Errorf("unexpected error: %v", err)
				}
			}
		}(g)
	}

	wg.Wait()
	close(drainDone)
	drainWg.Wait()

	if panicCount > 0 {
		t.Fatalf("%d goroutines panicked", panicCount)
	}
}

func TestStress_ConcurrentDrainAndDispatch(t *testing.T) {
	t.Parallel()

	const numExecutors = 5

	hub, conns, cleanup := stressTestHub(t, numExecutors, 10000)
	defer cleanup()

	// Start goroutines to drain messages from executors.
	drainDone := make(chan struct{})
	var drainWg sync.WaitGroup
	for _, ws := range conns {
		drainWg.Add(1)
		go func(ws *websocket.Conn) {
			defer drainWg.Done()
			for {
				select {
				case <-drainDone:
					return
				default:
				}
				ws.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
				_, _, err := ws.ReadMessage()
				if err != nil {
					select {
					case <-drainDone:
						return
					default:
						continue
					}
				}
			}
		}(ws)
	}

	var wg sync.WaitGroup
	var panicCount int
	var mu sync.Mutex

	// Goroutines dispatching hints.
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicCount++
					mu.Unlock()
					t.Errorf("dispatch goroutine %d panicked: %v", goroutineID, r)
				}
			}()

			for i := 0; i < 50; i++ {
				hint := &HintMessage{
					HintID:        fmt.Sprintf("drain-hint-%d-%d", goroutineID, i),
					JobID:         fmt.Sprintf("drain-job-%d-%d", goroutineID, i),
					ScheduleID:    "sched-drain-stress",
					ScheduledTime: "2026-02-25T10:00:00Z",
					TenantID:      "tenant-drain",
				}
				err := hub.DispatchHint(hint)
				// Draining executors may cause ErrNoExecutorAvailable.
				if err != nil && err != ErrNoExecutorAvailable && err != ErrExecutorOverloaded {
					t.Errorf("unexpected error: %v", err)
				}
			}
		}(g)
	}

	// Goroutines draining executors.
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicCount++
					mu.Unlock()
					t.Errorf("drain goroutine %d panicked: %v", goroutineID, r)
				}
			}()

			for i := 0; i < numExecutors; i++ {
				execID := fmt.Sprintf("stress-exec-%d", i)
				hub.DrainExecutor(execID)
				time.Sleep(time.Millisecond)
			}
		}(g)
	}

	wg.Wait()
	close(drainDone)
	drainWg.Wait()

	if panicCount > 0 {
		t.Fatalf("%d goroutines panicked", panicCount)
	}
}

func TestStress_ConcurrentConnectDisconnect(t *testing.T) {
	t.Parallel()

	auth := NewStaticTokenValidator("stress-token")
	logger := slog.Default()
	hub := NewExecutorHub(testHubConfig(), auth, nil, logger)

	ctx, cancel := context.WithCancel(context.Background())
	go hub.Run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleUpgrade)
	server := httptest.NewServer(mux)

	defer func() {
		cancel()
		<-hub.done
		server.Close()
	}()

	var wg sync.WaitGroup
	var panicCount int
	var mu sync.Mutex

	// Goroutines rapidly connecting and disconnecting.
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicCount++
					mu.Unlock()
					t.Errorf("connect goroutine %d panicked: %v", goroutineID, r)
				}
			}()

			for i := 0; i < 10; i++ {
				wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
				header := http.Header{}
				header.Set("Authorization", "Bearer stress-token")
				ws, _, err := websocket.DefaultDialer.Dial(wsURL, header)
				if err != nil {
					// Server might be shutting down.
					continue
				}

				execID := fmt.Sprintf("churn-exec-%d-%d", goroutineID, i)
				reg := RegisterMessage{
					ExecutorID:    execID,
					Tags:          nil,
					MaxConcurrent: 10,
				}
				data, err := EncodeMessage(MsgTypeRegister, reg)
				if err != nil {
					ws.Close()
					continue
				}
				if err := ws.WriteMessage(websocket.TextMessage, data); err != nil {
					ws.Close()
					continue
				}

				// Read RegisterAck.
				ws.SetReadDeadline(time.Now().Add(2 * time.Second))
				ws.ReadMessage()
				ws.SetReadDeadline(time.Time{})

				// Brief activity then disconnect.
				time.Sleep(time.Duration(5+goroutineID%10) * time.Millisecond)
				ws.Close()
			}
		}(g)
	}

	// Goroutines dispatching hints during connection churn.
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicCount++
					mu.Unlock()
					t.Errorf("dispatch goroutine %d panicked: %v", goroutineID, r)
				}
			}()

			for i := 0; i < 50; i++ {
				hint := &HintMessage{
					HintID:        fmt.Sprintf("churn-hint-%d-%d", goroutineID, i),
					JobID:         fmt.Sprintf("churn-job-%d-%d", goroutineID, i),
					ScheduleID:    "sched-churn",
					ScheduledTime: "2026-02-25T10:00:00Z",
					TenantID:      "tenant-churn",
				}
				// Errors expected during churn.
				hub.DispatchHint(hint)
				time.Sleep(2 * time.Millisecond)
			}
		}(g)
	}

	wg.Wait()

	// Allow grace periods to expire before cleanup.
	time.Sleep(600 * time.Millisecond)

	if panicCount > 0 {
		t.Fatalf("%d goroutines panicked", panicCount)
	}
}
