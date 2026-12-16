package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func guestUsageDate() string {
	return time.Now().UTC().Format("2006-01-02")
}

func (s *Store) GetTodayGuestUsage(ctx context.Context, clientIP string) (int, error) {
	var count int
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT use_count FROM guest_usage WHERE client_ip = ? AND date = ?`), clientIP, guestUsageDate()).Scan(&count)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("get guest usage: %w", translateErr(err))
	}
	return count, nil
}

func (s *Store) GetTodayGlobalGuestUsage(ctx context.Context) (int, error) {
	var count int
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT COALESCE(SUM(use_count), 0) FROM guest_usage WHERE date = ?`), guestUsageDate()).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("get global guest usage: %w", translateErr(err))
	}
	return count, nil
}

func (s *Store) IncrementGuestUsage(ctx context.Context, clientIP string) error {
	_, err := s.db.ExecContext(ctx, s.bind(`INSERT INTO guest_usage (client_ip, date, use_count) VALUES (?, ?, 1) ON CONFLICT(client_ip, date) DO UPDATE SET use_count = guest_usage.use_count + 1, updated_at = CURRENT_TIMESTAMP`), clientIP, guestUsageDate())
	return err
}
