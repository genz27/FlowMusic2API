package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	svc "flowmusic2api/internal/service"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"

	"github.com/gorilla/websocket"
)

func newStudioTestServer(t *testing.T, upstreamURL string) (*Server, *store.Store, http.Handler) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := config.Config{
		AppName:              "FlowMusic2API Studio Test",
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		CacheEnabled:         true,
		CacheStorageMode:     "local",
		CacheBaseURL:         "https://cdn.example.test",
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "studio.db"),
		FlowMusicBaseURL:     upstreamURL,
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "studio-key",
		AdminJWTSecret:       "studio-jwt-secret",
		UpstreamTimeout:      5 * time.Second,
		GenerationTimeout:    10 * time.Second,
		StreamIdleTimeout:    5 * time.Second,
		TokenRefreshInterval: time.Hour,
		TokenRefreshLead:     time.Minute,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		t.Fatalf("store.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		t.Fatalf("EnsureDefaults() error = %v", err)
	}
	flow := svc.NewFlowMusicClient(cfg)
	accounts := svc.NewAccountService(cfg, db, flow)
	cache := storage.NewCache(cfg, db, svc.NewHTTPClient(cfg, ""))
	t.Cleanup(cache.CloseIdleConnections)
	gen := svc.NewGenerationService(cfg, db, accounts, flow, cache)
	srv := New(cfg, db, flow, accounts, gen)
	return srv, db, srv.Handler()
}

func TestStudioDirectToolCallLyria4AndEditModes(t *testing.T) {
	var (
		mu        sync.Mutex
		toolCalls []string
		lastArgs  map[string]any
	)
	var mediaURL string
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("fake-audio-mp3"))
	}))
	t.Cleanup(media.Close)
	mediaURL = media.URL

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			part, _ := body["part"].(map[string]any)
			toolName, _ := part["tool_name"].(string)
			args, _ := part["args"].(map[string]any)
			mu.Lock()
			toolCalls = append(toolCalls, toolName)
			lastArgs = args
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":          "job-" + toolName,
				"conversation_id": "conv-direct-1",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__write_song_plan/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-999\",\"lyrics\":\"[Instrumental]\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-lyria__generate_song/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id_a\":\"clip-l4-a\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "clip-l4-a", "title": "Direct Synth", "audio_url": mediaURL + "/direct.mp3", "duration": 120.0},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:            "direct@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "direct-bearer",
		SubscriptionTier: "member",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	// 1) Direct SSE generate
	reqBody := `{"model":"lyria-4","mode":"direct","prompt":"warm synthwave","bpm":108,"duration_seconds":120,"instrumental":true,"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/music/generate status = %d body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "event: result") || !strings.Contains(rec.Body.String(), "clip-l4-a") {
		t.Fatalf("expected SSE result with clip-l4-a, got: %s", rec.Body.String())
	}
	mu.Lock()
	gotCalls := strings.Join(toolCalls, ",")
	mu.Unlock()
	if gotCalls != "lyria__write_song_plan,lyria__generate_song" {
		t.Fatalf("tool calls = %q, want lyria__write_song_plan,lyria__generate_song", gotCalls)
	}

	// 2) Edit mode (replace / inpaint)
	editBody := `{"reference_clip_id":"clip-src","edit_mode":"replace","prompt":"jazz guitar solo","region_edits":[{"start_s":15,"end_s":35}]}`
	editReq := httptest.NewRequest(http.MethodPost, "/v1/music/edit", strings.NewReader(editBody))
	editReq.Header.Set("Authorization", "Bearer studio-key")
	editRec := httptest.NewRecorder()
	handler.ServeHTTP(editRec, editReq)
	if editRec.Code != http.StatusOK {
		t.Fatalf("POST /v1/music/edit status = %d body = %s", editRec.Code, editRec.Body.String())
	}
	mu.Lock()
	sp := lastArgs["song_plan_id"]
	mu.Unlock()
	if sp != "plan-999" {
		t.Fatalf("edit lyria__generate_song song_plan_id = %v, want plan-999", sp)
	}
}

func TestStudioMonoDualTrackProtocol(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("mono-audio"))
	}))
	t.Cleanup(media.Close)

	var sawMonoFlag bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/mono/conversation":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if cc, ok := body["client_context"].(map[string]any); ok && cc["is_mono_app"] == true {
				sawMonoFlag = true
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"conversation_id": "mono-conv-1", "job_id": "mono-job-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/conversations/mono-conv-1/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: heartbeat\ndata: {}\n\n")
			_, _ = fmt.Fprint(w, "event: activity\ndata: {\"label\":\"Composing\"}\n\n")
			_, _ = fmt.Fprint(w, "event: generated_title\ndata: {\"title\":\"Mono Dream\"}\n\n")
			_, _ = fmt.Fprint(w, "event: task_status\ndata: {\"state\":{\"status\":\"succeeded\"},\"clip_id\":\"mono-clip-1\"}\n\n")
			_, _ = fmt.Fprint(w, "event: run_ended\ndata: {\"outcome\":\"completed\"}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"clips": []map[string]any{
					{"id": "mono-clip-1", "title": "Mono Dream", "audio_url": media.URL + "/mono.mp3", "duration": 64.0},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "mono@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "mono-bearer",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/music/generate", strings.NewReader(`{"model":"lyria-4","mode":"chat","protocol":"mono","prompt":"ambient chill"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Mono generate status = %d body = %s", rec.Code, rec.Body.String())
	}
	if !sawMonoFlag {
		t.Fatalf("expected client_context.is_mono_app=true in Mono request")
	}
	if !strings.Contains(rec.Body.String(), "mono-clip-1") {
		t.Fatalf("expected mono-clip-1 in response, got: %s", rec.Body.String())
	}
}

func TestStudioStemsDownloadUploadCoverVideoAndSettings(t *testing.T) {
	var (
		modelsCalls atomic.Int32
		wmEnabled   atomic.Bool
	)
	wmEnabled.Store(true)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__api/stems/clip/clip-s1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"stems": map[string]string{
					"vocals":       base64.StdEncoding.EncodeToString([]byte("vocals-m4a-bytes")),
					"instrumental": base64.StdEncoding.EncodeToString([]byte("inst-m4a-bytes")),
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/download/audio/clip-s1":
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write([]byte("RIFF-WAV-STREAM"))
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1", "operation_id": "op-up-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/producer/upload-audio/up-1/upload-check-status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "decision": "allowed", "has_vocals": true, "has_cid_match": false})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/up-1/confirm":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/upload-audio/up-1/remove-vocals":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_id": "up-1-novocals", "status": "ok"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/v2/clip/up-1/transcription-status":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "lyrics": "hello world"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/generate/image":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"image_id": "img-77", "image_url": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/video/generate":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "vjob-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/video/status/vjob-1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "complete", "video_id": "vid-1", "video_url": ""})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/music-video/social-quota":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"remaining": 5})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/models":
			modelsCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{{"public_name": "Lyria 4", "is_default": true}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/settings/enable-watermark":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"enable_watermark": wmEnabled.Load()})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/users/settings/enable-watermark":
			var body struct {
				EnableWatermark bool `json:"enable_watermark"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			wmEnabled.Store(body.EnableWatermark)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/settings/safe-mode":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"safe_mode": false})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:            "studio@example.test",
		ProtocolMode:     "bearer",
		FlowBearer:       "studio-bearer",
		SubscriptionTier: "member",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	// 1) Stems separation + local caching
	req := httptest.NewRequest(http.MethodGet, "/v1/music/clips/clip-s1/stems", nil)
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "https://cdn.example.test/tmp/") || !strings.Contains(rec.Body.String(), "vocals") {
		t.Fatalf("stems failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2) Streaming WAV download
	dlReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/clip-s1/download?format=wav&api_key=studio-key", nil)
	dlRec := httptest.NewRecorder()
	handler.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK || dlRec.Body.String() != "RIFF-WAV-STREAM" {
		t.Fatalf("download failed: status=%d body=%q", dlRec.Code, dlRec.Body.String())
	}

	// 3) Audio Upload + Check + Confirm
	var formBuf bytes.Buffer
	mw := multipart.NewWriter(&formBuf)
	fw, _ := mw.CreateFormFile("file", "demo.mp3")
	_, _ = io.WriteString(fw, "fake-upload-audio")
	_ = mw.Close()
	upReq := httptest.NewRequest(http.MethodPost, "/v1/music/upload", &formBuf)
	upReq.Header.Set("Authorization", "Bearer studio-key")
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upRec := httptest.NewRecorder()
	handler.ServeHTTP(upRec, upReq)
	if upRec.Code != http.StatusOK || !strings.Contains(upRec.Body.String(), `"clip_id":"up-1"`) {
		t.Fatalf("upload failed: status=%d body=%s", upRec.Code, upRec.Body.String())
	}

	// 4) Remove vocals & transcription
	rvReq := httptest.NewRequest(http.MethodPost, "/v1/music/clips/up-1/remove-vocals", strings.NewReader(`{}`))
	rvReq.Header.Set("Authorization", "Bearer studio-key")
	rvRec := httptest.NewRecorder()
	handler.ServeHTTP(rvRec, rvReq)
	if rvRec.Code != http.StatusOK || !strings.Contains(rvRec.Body.String(), "up-1-novocals") {
		t.Fatalf("remove-vocals failed: %d %s", rvRec.Code, rvRec.Body.String())
	}

	trReq := httptest.NewRequest(http.MethodGet, "/v1/music/clips/up-1/transcription", nil)
	trReq.Header.Set("Authorization", "Bearer studio-key")
	trRec := httptest.NewRecorder()
	handler.ServeHTTP(trRec, trReq)
	if trRec.Code != http.StatusOK || !strings.Contains(trRec.Body.String(), "hello world") {
		t.Fatalf("transcription failed: %d %s", trRec.Code, trRec.Body.String())
	}

	// 5) Cover image & Veo video & quota
	covReq := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"neon synth"}`))
	covReq.Header.Set("Authorization", "Bearer studio-key")
	covRec := httptest.NewRecorder()
	handler.ServeHTTP(covRec, covReq)
	if covRec.Code != http.StatusOK || !strings.Contains(covRec.Body.String(), "img-77") {
		t.Fatalf("cover image failed: %d %s", covRec.Code, covRec.Body.String())
	}

	vidReq := httptest.NewRequest(http.MethodPost, "/v1/video/generate", strings.NewReader(`{"image_id":"img-77","prompt":"slow zoom","wait":true}`))
	vidReq.Header.Set("Authorization", "Bearer studio-key")
	vidRec := httptest.NewRecorder()
	handler.ServeHTTP(vidRec, vidReq)
	if vidRec.Code != http.StatusOK || !strings.Contains(vidRec.Body.String(), "vid-1") {
		t.Fatalf("video generate failed: %d %s", vidRec.Code, vidRec.Body.String())
	}

	// 6) Upstream models cached across repeated requests
	for i := 0; i < 3; i++ {
		mReq := httptest.NewRequest(http.MethodGet, "/v1/models/upstream", nil)
		mReq.Header.Set("Authorization", "Bearer studio-key")
		mRec := httptest.NewRecorder()
		handler.ServeHTTP(mRec, mReq)
		if mRec.Code != http.StatusOK {
			t.Fatalf("upstream models failed: %d", mRec.Code)
		}
	}
	if modelsCalls.Load() != 1 {
		t.Fatalf("expected 1 cached upstream models call, got %d", modelsCalls.Load())
	}

	// 7) Watermark settings update
	setReq := httptest.NewRequest(http.MethodPatch, "/v1/account/settings", strings.NewReader(`{"enable_watermark":false}`))
	setReq.Header.Set("Authorization", "Bearer studio-key")
	setRec := httptest.NewRecorder()
	handler.ServeHTTP(setRec, setReq)
	if setRec.Code != http.StatusOK || !strings.Contains(setRec.Body.String(), `"enable_watermark":false`) {
		t.Fatalf("update settings failed: %d %s", setRec.Code, setRec.Body.String())
	}
}

func TestStudioRateLimitCooldownFailsOverWithoutBanning(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("ok-audio"))
	}))
	t.Cleanup(media.Close)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "Bearer bearer-limited" {
			w.Header().Set("X-RateLimit-Retry-After", "60")
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/conversation":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-ok"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/messages/job-ok/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-ok\"}}}\n\nevent: final\ndata: {}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": []map[string]any{{"id": "clip-ok", "title": "Recovered", "audio_url": media.URL + "/ok.mp3"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	srv, db, handler := newStudioTestServer(t, upstream.URL)
	id1, _ := db.CreateAccount(context.Background(), domain.Account{Email: "limited@example.test", ProtocolMode: "bearer", FlowBearer: "bearer-limited"})
	_, _ = db.CreateAccount(context.Background(), domain.Account{Email: "healthy@example.test", ProtocolMode: "bearer", FlowBearer: "bearer-healthy"})

	req := httptest.NewRequest(http.MethodPost, "/v1/music/generations", strings.NewReader(`{"model":"lyria-4","prompt":"cool jazz"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "clip-ok") {
		t.Fatalf("expected failover to healthy account on 429, got %d %s", rec.Code, rec.Body.String())
	}

	// Verify account 1 is in cooldown, STILL active, and has 0 error_count!
	if _, cooling := srv.accounts.CooldownUntil(id1); !cooling {
		t.Fatalf("expected account %d to be placed in rate-limit cooldown", id1)
	}
	acc1, err := db.GetAccount(context.Background(), id1)
	if err != nil {
		t.Fatalf("GetAccount() error = %v", err)
	}
	if !acc1.IsActive || acc1.ErrorCount != 0 {
		t.Fatalf("rate-limited account should not be penalized or banned: %+v", acc1)
	}
}

func TestStudioRealtimeWebSocketBridge(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws/realtime" {
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var auth map[string]any
		if err := conn.ReadJSON(&auth); err != nil {
			return
		}
		if auth["type"] != "authenticate" || auth["token"] != "ws-jwt-token" {
			_ = conn.WriteJSON(map[string]any{"type": "error", "message": "bad auth"})
			return
		}
		_ = conn.WriteJSON(map[string]any{"type": "authenticated"})
		var cmd map[string]any
		if err := conn.ReadJSON(&cmd); err != nil {
			return
		}
		_ = conn.WriteJSON(map[string]any{"type": "state", "echo": cmd["type"]})
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "ws@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "ws-jwt-token",
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}
	apiSrv := httptest.NewServer(handler)
	t.Cleanup(apiSrv.Close)

	wsURL := "ws" + strings.TrimPrefix(apiSrv.URL, "http") + "/v1/realtime/music?api_key=studio-key"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial(%s) error = %v", wsURL, err)
	}
	defer conn.Close()

	var first map[string]any
	if err := conn.ReadJSON(&first); err != nil {
		t.Fatalf("ReadJSON(auth) error = %v", err)
	}
	if first["type"] != "authenticated" {
		t.Fatalf("first WS message = %+v, want authenticated", first)
	}
	if err := conn.WriteJSON(map[string]any{"type": "setPrompts", "prompts": []map[string]any{{"text": "ambient", "weight": 1.0}}}); err != nil {
		t.Fatalf("WriteJSON(setPrompts) error = %v", err)
	}
	var second map[string]any
	if err := conn.ReadJSON(&second); err != nil {
		t.Fatalf("ReadJSON(echo) error = %v", err)
	}
	if second["type"] != "state" || second["echo"] != "setPrompts" {
		t.Fatalf("unexpected WS echo: %+v", second)
	}
}
