package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/store"
)

func BenchmarkExtractSupabaseJWT(b *testing.B) {
	session := map[string]any{
		"access_token":  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwiYXVkIjoiYXV0aGVudGljYXRlZCJ9.signature",
		"refresh_token": "refresh-token-value",
		"user": map[string]any{
			"id":    "3edf5c17-4869-4783-a8e8-a4bb1c8cfe84",
			"email": "bench@example.test",
		},
	}
	raw, _ := json.Marshal(session)
	full := "base64-" + base64.StdEncoding.EncodeToString(raw)
	mid := len(full) / 2
	cookie := fmt.Sprintf("mono_app=1; sb-sb-auth-token.0=%s; sb-sb-auth-token.1=%s", full[:mid], full[mid:])

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tok := extractSupabaseJWT(cookie)
			if tok == "" {
				b.Fatal("empty jwt")
			}
		}
	})
}

func BenchmarkCompactMusicPrompt(b *testing.B) {
	prompt := "一首可爱猫猫电子流行歌曲，中文，轻快，副歌抓耳；必须直接生成音乐，不要只回复文字，不要解释，不要生成图片和封面，write a catchy chorus song."
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			out := compactMusicPrompt(prompt)
			if out == "" {
				b.Fatal("empty prompt")
			}
		}
	})
}

func BenchmarkParseConversationStreamEvent(b *testing.B) {
	data := `{"status":"end","part":{"part_kind":"tool-return","tool_name":"audio__create_song","args":{"title":"Neon Rain","sound_prompt":"dreamy synthwave 110 bpm"},"content":{"operation_id":"op-123456","clip_ids":["11111111-1111-1111-1111-111111111111","22222222-2222-2222-2222-222222222222"]}}}`
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ev := parseConversationStreamEvent("part", data)
			if len(ev.ClipIDs) != 2 {
				b.Fatalf("unexpected clips: %+v", ev)
			}
		}
	})
}

func BenchmarkAccountAcquireLeaseContended(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "bench.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin",
		DefaultAPIKey:        "bench-key",
		TokenRefreshLead:     time.Minute,
		TokenRefreshInterval: time.Hour,
		GenerationTimeout:    time.Minute,
	}
	db, err := store.New(ctx, cfg)
	if err != nil {
		b.Fatalf("store.New() err=%v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		b.Fatalf("Migrate() err=%v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		b.Fatalf("EnsureDefaults() err=%v", err)
	}
	for i := 0; i < 4; i++ {
		if _, err := db.CreateAccount(ctx, domain.Account{
			Email:        fmt.Sprintf("lease-%d@example.test", i),
			ProtocolMode: "bearer",
			FlowBearer:   fmt.Sprintf("bearer-%d", i),
		}); err != nil {
			b.Fatalf("CreateAccount() err=%v", err)
		}
	}
	accounts := NewAccountService(cfg, db, NewFlowMusicClient(cfg))

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			acc, release, err := accounts.AcquireLeaseExcluding(ctx, nil, 10*time.Second)
			if err != nil || acc == nil {
				b.Fatalf("AcquireLeaseExcluding() err=%v", err)
			}
			release()
		}
	})
}
