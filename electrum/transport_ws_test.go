package electrum

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
)

// TestWebSocketTransportConcurrentSendMessage checks that many goroutines can
// send on one transport at the same time. Without write serialization the
// gorilla/websocket connection panics with "concurrent write to websocket
// connection".
func TestWebSocketTransportConcurrentSendMessage(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	transport, err := NewWebSocketTransport(context.Background(), url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()

	const senders = 32
	const messagesPerSender = 200
	payload := []byte(strings.Repeat("x", 4096))

	var wg sync.WaitGroup
	errs := make(chan error, senders*messagesPerSender)
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < messagesPerSender; j++ {
				if err := transport.SendMessage(payload); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("send failed: %v", err)
	}
}

// TestWebSocketTransportCloseWhileSending checks that Close can run while
// other goroutines send. Close writes the close frame on the same connection
// as SendMessage, so it must hold writeMutex too; without it the connection
// panics with "concurrent write to websocket connection" or the race detector
// reports a data race.
func TestWebSocketTransportCloseWhileSending(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	payload := []byte(strings.Repeat("x", 4096))

	const rounds = 50
	const senders = 8
	for round := 0; round < rounds; round++ {
		transport, err := NewWebSocketTransport(context.Background(), url, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Each sender keeps sending until the closed connection makes a send
		// fail. Close runs only once every sender has made its first send, so
		// the close frame is written while sends are in flight.
		var started, stopped sync.WaitGroup
		started.Add(senders)
		stopped.Add(senders)
		for i := 0; i < senders; i++ {
			go func() {
				defer stopped.Done()
				first := true
				for {
					err := transport.SendMessage(payload)
					if first {
						started.Done()
						first = false
					}
					if err != nil {
						return
					}
				}
			}()
		}

		started.Wait()
		_ = transport.Close()
		stopped.Wait()
	}
}
