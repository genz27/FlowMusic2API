package store

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
)

func BenchmarkGetAdminConfigParallel(b *testing.B) {
	ctx := context.Background()
	db := newBenchStore(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cfg, err := db.GetAdminConfig(ctx)
			if err != nil || cfg == nil {
				b.Fatalf("GetAdminConfig() err=%v cfg=%v", err, cfg)
			}
		}
	})
}

func BenchmarkGetAdminConfigSnapshotParallel(b *testing.B) {
	ctx := context.Background()
	db := newBenchStore(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cfg, err := db.GetAdminConfigSnapshot(ctx)
			if err != nil || cfg == nil {
				b.Fatalf("GetAdminConfigSnapshot() err=%v cfg=%v", err, cfg)
			}
		}
	})
}

func BenchmarkGetActiveAccountsParallel(b *testing.B) {
	ctx := context.Background()
	db := newBenchStore(b)
	for i := 0; i < 20; i++ {
		if _, err := db.CreateAccount(ctx, domain.Account{
			Email:        fmt.Sprintf("bench-%d@example.test", i),
			ProtocolMode: "bearer",
			FlowBearer:   fmt.Sprintf("bearer-%d", i),
		}); err != nil {
			b.Fatalf("CreateAccount() err=%v", err)
		}
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			accounts, err := db.GetActiveAccounts(ctx)
			if err != nil || len(accounts) != 20 {
				b.Fatalf("GetActiveAccounts() err=%v len=%d", err, len(accounts))
			}
		}
	})
}

func BenchmarkGetActiveAccountsSnapshotParallel(b *testing.B) {
	ctx := context.Background()
	db := newBenchStore(b)
	for i := 0; i < 20; i++ {
		if _, err := db.CreateAccount(ctx, domain.Account{
			Email:        fmt.Sprintf("bench-snap-%d@example.test", i),
			ProtocolMode: "bearer",
			FlowBearer:   fmt.Sprintf("bearer-%d", i),
		}); err != nil {
			b.Fatalf("CreateAccount() err=%v", err)
		}
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			accounts, err := db.GetActiveAccountsSnapshot(ctx)
			if err != nil || len(accounts) != 20 {
				b.Fatalf("GetActiveAccountsSnapshot() err=%v len=%d", err, len(accounts))
			}
		}
	})
}

func BenchmarkSQLiteConcurrentWrites(b *testing.B) {
	ctx := context.Background()
	db := newBenchStore(b)
	accountID, err := db.CreateAccount(ctx, domain.Account{
		Email:        "write-bench@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   "bearer-write",
	})
	if err != nil {
		b.Fatalf("CreateAccount() err=%v", err)
	}
	var busyErrs atomic.Int64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := db.IncrementAccountStat(ctx, accountID, "music", true); err != nil {
				busyErrs.Add(1)
			}
			if err := db.TouchAccountUsed(ctx, accountID); err != nil {
				busyErrs.Add(1)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(busyErrs.Load()), "write_errors")
}

func newBenchStore(b *testing.B) *Store {
	b.Helper()
	ctx := context.Background()
	dir := b.TempDir()
	cfg := config.Config{
		AppName:              "FlowMusic2API Bench",
		DataDir:              dir,
		CacheDir:             filepath.Join(dir, "tmp"),
		CacheTimeout:         7200,
		CacheStorageMode:     "local",
		CacheS3UseSSL:        true,
		DatabaseDriver:       "sqlite",
		DatabaseURL:          filepath.Join(dir, "flowmusic2api.db"),
		DefaultAdminUser:     "admin",
		DefaultAdminPassword: "admin-secret",
		DefaultAPIKey:        "test-api-key",
		TokenRefreshInterval: time.Hour,
		TokenRefreshLead:     10 * time.Minute,
		GenerationTimeout:    15 * time.Minute,
	}
	db, err := New(ctx, cfg)
	if err != nil {
		b.Fatalf("New() error = %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		b.Fatalf("Migrate() error = %v", err)
	}
	if err := db.EnsureDefaults(ctx); err != nil {
		b.Fatalf("EnsureDefaults() error = %v", err)
	}
	return db
}
