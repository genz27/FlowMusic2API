package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  16 * 1024,
	WriteBufferSize: 64 * 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// handleRealtimeMusicWS bridges browser WebSocket clients to FlowMusic's
// Lyria RealTime music stream (wss://wb.flowmusic.app/ws/realtime).
func (s *Server) handleRealtimeMusicWS(w http.ResponseWriter, r *http.Request) {
	spaceVersionID := strings.TrimSpace(r.URL.Query().Get("space_version_id"))
	s.bridgeUpstreamWS(w, r, "/ws/realtime", func(bearer string) map[string]any {
		msg := map[string]any{
			"type":  "authenticate",
			"token": bearer,
		}
		if spaceVersionID != "" {
			msg["space_version_id"] = spaceVersionID
		}
		return msg
	})
}

// handleRealtimeVoiceWS bridges browser WebSocket clients to FlowMusic's
// Voice Producer bidirectional audio channel (wss://wb.flowmusic.app/ws).
func (s *Server) handleRealtimeVoiceWS(w http.ResponseWriter, r *http.Request) {
	conversationID := strings.TrimSpace(r.URL.Query().Get("conversation_id"))
	s.bridgeUpstreamWS(w, r, "/ws", func(bearer string) map[string]any {
		msg := map[string]any{
			"type":  "authenticate",
			"token": bearer,
		}
		if conversationID != "" {
			msg["conversation_id"] = conversationID
		}
		return msg
	})
}

func (s *Server) bridgeUpstreamWS(w http.ResponseWriter, r *http.Request, upstreamPath string, authFrame func(bearer string) map[string]any) {
	account, release, err := s.studio.AcquireRealtimeAccount(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusServiceUnavailable, err)
		return
	}
	defer release()

	upstream, err := s.studio.Client().DialUpstreamWebSocket(r.Context(), *account, upstreamPath)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	defer upstream.Close()

	bearer := s.studio.Client().ResolveAccountBearer(*account)
	if err := upstream.WriteJSON(authFrame(bearer)); err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}

	client, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer client.Close()

	var (
		clientMu   sync.Mutex
		upstreamMu sync.Mutex
		done       = make(chan struct{})
		once       sync.Once
	)
	finish := func() {
		once.Do(func() {
			close(done)
			_ = client.Close()
			_ = upstream.Close()
		})
	}

	writeClient := func(msgType int, data []byte) error {
		clientMu.Lock()
		defer clientMu.Unlock()
		_ = client.SetWriteDeadline(time.Now().Add(30 * time.Second))
		return client.WriteMessage(msgType, data)
	}
	writeUpstream := func(msgType int, data []byte) error {
		upstreamMu.Lock()
		defer upstreamMu.Unlock()
		_ = upstream.SetWriteDeadline(time.Now().Add(30 * time.Second))
		return upstream.WriteMessage(msgType, data)
	}

	// Keepalive pings for both connections
	go func() {
		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				clientMu.Lock()
				_ = client.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				clientMu.Unlock()
				upstreamMu.Lock()
				_ = upstream.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				upstreamMu.Unlock()
			}
		}
	}()

	// Upstream -> Client pump
	go func() {
		defer finish()
		for {
			msgType, data, err := upstream.ReadMessage()
			if err != nil {
				return
			}
			if err := writeClient(msgType, data); err != nil {
				return
			}
		}
	}()

	// Client -> Upstream pump (filters duplicate raw authenticate frames to keep token server-side)
	defer finish()
	for {
		msgType, data, err := client.ReadMessage()
		if err != nil {
			return
		}
		if msgType == websocket.TextMessage {
			var probe struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(data, &probe) == nil && probe.Type == "authenticate" {
				continue
			}
		}
		if err := writeUpstream(msgType, data); err != nil {
			return
		}
	}
}
