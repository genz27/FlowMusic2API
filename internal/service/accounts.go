package service

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/store"

	"golang.org/x/sync/singleflight"
)

const maxConcurrentTokenRefreshes = 8

type leaseEntry struct {
	token     uint64
	expiresAt time.Time
}

type AccountService struct {
	cfg    config.Config
	db     *store.Store
	client *FlowMusicClient

	leaseMu        sync.Mutex
	leases         map[int64][]leaseEntry
	cooldowns      map[int64]time.Time
	nextLeaseToken uint64
	leaseNotify    chan struct{}
	leaseWaiters   int

	refreshSF singleflight.Group
}

func NewAccountService(cfg config.Config, db *store.Store, client *FlowMusicClient) *AccountService {
	return &AccountService{
		cfg:         cfg,
		db:          db,
		client:      client,
		leases:      make(map[int64][]leaseEntry),
		cooldowns:   make(map[int64]time.Time),
		leaseNotify: make(chan struct{}),
	}
}

// MarkAccountCooldown temporarily skips an account after upstream HTTP 429 rate
// limiting without incrementing error counters or permanently disabling it.
func (s *AccountService) MarkAccountCooldown(id int64, d time.Duration) {
	if id <= 0 {
		return
	}
	if d <= 0 {
		d = 30 * time.Second
	}
	until := time.Now().UTC().Add(d)
	s.leaseMu.Lock()
	if s.cooldowns == nil {
		s.cooldowns = make(map[int64]time.Time)
	}
	if existing, ok := s.cooldowns[id]; !ok || until.After(existing) {
		s.cooldowns[id] = until
	}
	s.leaseMu.Unlock()
}

// CooldownUntil returns the rate-limit cooldown deadline for an account if active.
func (s *AccountService) CooldownUntil(id int64) (time.Time, bool) {
	now := time.Now().UTC()
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	until, ok := s.cooldowns[id]
	if !ok || !until.After(now) {
		return time.Time{}, false
	}
	return until, true
}

func (s *AccountService) Start(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.TokenRefreshInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.RunRefreshOnce(ctx)
			}
		}
	}()
}

func (s *AccountService) RunRefreshOnce(ctx context.Context) {
	cfg, err := s.db.GetTokenRefreshConfig(ctx)
	if err != nil || cfg == nil || !cfg.Enabled || !cfg.ATAutoRefreshEnabled {
		return
	}
	accounts, err := s.db.GetActiveAccountsSnapshot(ctx)
	if err != nil {
		return
	}
	lead := time.Duration(cfg.RefreshBeforeExpiryMs) * time.Second
	if lead <= 0 {
		lead = s.cfg.TokenRefreshLead
	}
	now := time.Now().UTC()
	var due []int64
	for _, account := range accounts {
		if s.isLeased(account.ID, now) {
			continue
		}
		if !account.AutoRefreshEnabled || !canRefreshAccount(account) || !shouldRefreshAccount(account, lead, now) {
			continue
		}
		due = append(due, account.ID)
	}
	if len(due) == 0 {
		return
	}
	if len(due) == 1 {
		_, _ = s.RefreshAccount(ctx, due[0])
		return
	}
	workers := maxConcurrentTokenRefreshes
	if len(due) < workers {
		workers = len(due)
	}
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for _, id := range due {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(accountID int64) {
			defer wg.Done()
			defer func() { <-sem }()
			_, _ = s.RefreshAccount(ctx, accountID)
		}(id)
	}
	wg.Wait()
}

func (s *AccountService) RefreshAccount(ctx context.Context, id int64) (*domain.Account, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := strconv.FormatInt(id, 10)
	ch := s.refreshSF.DoChan(key, func() (any, error) {
		timeout := s.cfg.UpstreamTimeout
		if timeout <= 0 {
			timeout = 2 * time.Minute
		}
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		return s.refreshAccountDirect(opCtx, id)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		var acc *domain.Account
		if res.Val != nil {
			acc = res.Val.(*domain.Account)
		}
		if acc != nil {
			cp := *acc
			return &cp, res.Err
		}
		return nil, res.Err
	}
}

func (s *AccountService) refreshAccountDirect(ctx context.Context, id int64) (*domain.Account, error) {
	account, err := s.db.GetAccount(ctx, id)
	if err != nil {
		return nil, err
	}
	s.applyDefaultProxy(ctx, account)
	updated, err := s.refreshAccountByProtocol(ctx, *account)
	now := time.Now().UTC()
	if err != nil {
		fields := map[string]any{
			"last_refresh_at":     now,
			"last_refresh_result": err.Error(),
		}
		if strings.TrimSpace(updated.Email) != "" && updated.Email != account.Email {
			fields["email"] = updated.Email
		}
		if strings.TrimSpace(updated.Name) != "" && updated.Name != account.Name {
			fields["name"] = updated.Name
		}
		if strings.TrimSpace(updated.RefreshToken) != "" && updated.RefreshToken != account.RefreshToken {
			fields["refresh_token"] = updated.RefreshToken
		}
		if strings.TrimSpace(updated.ProviderToken) != "" && updated.ProviderToken != account.ProviderToken {
			fields["provider_token"] = updated.ProviderToken
		}
		if strings.TrimSpace(updated.ProviderRefreshToken) != "" && updated.ProviderRefreshToken != account.ProviderRefreshToken {
			fields["provider_refresh_token"] = updated.ProviderRefreshToken
		}
		if strings.TrimSpace(updated.FlowBearer) != "" && updated.FlowBearer != account.FlowBearer {
			fields["flow_bearer"] = updated.FlowBearer
		}
		if updated.ExpiresAt != nil {
			fields["expires_at"] = nullableTimeArg(updated.ExpiresAt)
		}
		if updated.ATExpires != nil {
			fields["at_expires"] = nullableTimeArg(updated.ATExpires)
		}
		_ = s.db.UpdateAccountFields(ctx, id, fields)
		return account, err
	}
	fields := map[string]any{
		"email":                  firstNonEmpty(updated.Email, account.Email),
		"name":                   updated.Name,
		"refresh_token":          updated.RefreshToken,
		"access_token":           updated.AccessToken,
		"provider_token":         updated.ProviderToken,
		"provider_refresh_token": updated.ProviderRefreshToken,
		"flow_bearer":            updated.FlowBearer,
		"expires_at":             nullableTimeArg(updated.ExpiresAt),
		"at_expires":             nullableTimeArg(updated.ATExpires),
		"last_refresh_at":        now,
		"last_refresh_result":    updated.LastRefreshResult,
	}
	if strings.TrimSpace(updated.Cookies) != "" {
		fields["cookies"] = updated.Cookies
	}
	if err := s.db.UpdateAccountFields(ctx, id, fields); err != nil {
		return nil, err
	}
	updated.ID = id
	return &updated, nil
}

func (s *AccountService) RefreshCredits(ctx context.Context, id int64) (*domain.Account, error) {
	account, err := s.db.GetAccount(ctx, id)
	if err != nil {
		return nil, err
	}
	s.applyDefaultProxy(ctx, account)
	account, err = s.ensureFreshBearerForManualRequest(ctx, account)
	if err != nil {
		return account, err
	}
	info, err := s.client.GetCredits(ctx, *account)
	if err != nil {
		return account, err
	}
	_ = s.db.UpdateAccountFields(ctx, id, map[string]any{
		"credits":           int(info.CreditsRemaining),
		"tokens_remaining":  info.TokensRemaining,
		"subscription_tier": info.SubscriptionTier,
	})
	return s.db.GetAccount(ctx, id)
}

func (s *AccountService) ensureFreshBearerForManualRequest(ctx context.Context, account *domain.Account) (*domain.Account, error) {
	if account == nil {
		return nil, fmt.Errorf("account is nil")
	}
	now := time.Now().UTC()
	_, refreshLead := s.tokenRefreshPolicy(ctx)
	needsRefresh := canRefreshAccount(*account) && (!hasCurrentFlowBearer(*account, now) || (account.AutoRefreshEnabled && shouldRefreshAccount(*account, refreshLead, now)))
	if !needsRefresh {
		return account, nil
	}
	refreshed, err := s.RefreshAccount(ctx, account.ID)
	if err != nil {
		if hasCurrentFlowBearer(*account, now) {
			return account, nil
		}
		return account, err
	}
	s.applyDefaultProxy(ctx, refreshed)
	return refreshed, nil
}

func (s *AccountService) Acquire(ctx context.Context) (*domain.Account, error) {
	return s.AcquireExcluding(ctx, nil)
}

func (s *AccountService) AcquireExcluding(ctx context.Context, excluded map[int64]struct{}) (*domain.Account, error) {
	return s.acquireExcluding(ctx, excluded)
}

func (s *AccountService) AcquireLeaseExcluding(ctx context.Context, excluded map[int64]struct{}, leaseTTL time.Duration) (*domain.Account, func(), error) {
	if leaseTTL <= 0 {
		leaseTTL = s.cfg.GenerationTimeout
	}
	if leaseTTL <= 0 {
		leaseTTL = 10 * time.Minute
	}
	var skipped map[int64]struct{}
	var lastErr error
	var waitTimer *time.Timer
	defer func() {
		if waitTimer != nil {
			if !waitTimer.Stop() {
				select {
				case <-waitTimer.C:
				default:
				}
			}
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, func() {}, err
		}
		accounts, err := s.db.GetActiveAccountsSnapshot(ctx)
		if err != nil {
			return nil, func() {}, err
		}
		pollingMode := s.isPollingCallMode(ctx)
		refreshEnabled, refreshLead := s.tokenRefreshPolicy(ctx)
		defaultProxy := s.effectiveDefaultProxy(ctx)
		now := time.Now().UTC()

		// Pick the best eligible account with the lowest current in-flight count
		// in a single pass under leaseMu, waking waiters immediately on release.
		chosenIdx, leaseToken, anyAtCapacity, earliestExpiry, waitCh := s.selectAndLeaseCandidate(
			accounts, excluded, skipped, pollingMode, refreshEnabled, refreshLead, now, leaseTTL,
		)
		if chosenIdx < 0 {
			if !anyAtCapacity {
				if lastErr != nil {
					return nil, func() {}, fmt.Errorf("no active FlowMusic account with usable Bearer token; last refresh error: %w", lastErr)
				}
				return nil, func() {}, fmt.Errorf("no active FlowMusic account with usable Bearer token")
			}
			waitErr := s.waitForLeaseEvent(ctx, waitCh, earliestExpiry, &waitTimer)
			if waitErr != nil {
				return nil, func() {}, waitErr
			}
			continue
		}

		account := accounts[chosenIdx]
		if strings.TrimSpace(account.ProxyURL) == "" {
			account.ProxyURL = defaultProxy
		}
		var once sync.Once
		release := func() {
			once.Do(func() {
				s.releaseLeaseToken(account.ID, leaseToken)
			})
		}

		if refreshEnabled && account.AutoRefreshEnabled && canRefreshAccount(account) && shouldRefreshAccount(account, refreshLead, now) {
			refreshed, err := s.RefreshAccount(ctx, account.ID)
			if err != nil {
				lastErr = err
				if hasCurrentFlowBearer(account, now) {
					return &account, release, nil
				}
				release()
				if skipped == nil {
					skipped = make(map[int64]struct{}, 4)
				}
				skipped[account.ID] = struct{}{}
				continue
			}
			if refreshed != nil && hasCurrentFlowBearer(*refreshed, now) {
				if strings.TrimSpace(refreshed.ProxyURL) == "" {
					refreshed.ProxyURL = defaultProxy
				}
				return refreshed, release, nil
			}
			release()
			if skipped == nil {
				skipped = make(map[int64]struct{}, 4)
			}
			skipped[account.ID] = struct{}{}
			continue
		}

		return &account, release, nil
	}
}

func (s *AccountService) selectAndLeaseCandidate(
	accounts []domain.Account,
	excluded map[int64]struct{},
	skipped map[int64]struct{},
	pollingMode bool,
	refreshEnabled bool,
	refreshLead time.Duration,
	now time.Time,
	leaseTTL time.Duration,
) (chosenIdx int, token uint64, anyAtCapacity bool, earliestExpiry time.Time, waitCh chan struct{}) {
	chosenIdx = -1
	bestInFlight := 1 << 30

	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	if s.leases == nil {
		s.leases = make(map[int64][]leaseEntry)
	}
	if s.leaseNotify == nil {
		s.leaseNotify = make(chan struct{})
	}
	waitCh = s.leaseNotify

	for i := range accounts {
		account := accounts[i]
		if excluded != nil {
			if _, skip := excluded[account.ID]; skip {
				continue
			}
		}
		if skipped != nil {
			if _, skip := skipped[account.ID]; skip {
				continue
			}
		}
		usableNow := hasCurrentFlowBearer(account, now)
		refreshable := refreshEnabled && account.AutoRefreshEnabled && canRefreshAccount(account) && shouldRefreshAccount(account, refreshLead, now)
		if !usableNow && !refreshable {
			continue
		}

		if until, ok := s.cooldowns[account.ID]; ok {
			if until.After(now) {
				anyAtCapacity = true
				if earliestExpiry.IsZero() || until.Before(earliestExpiry) {
					earliestExpiry = until
				}
				continue
			}
			delete(s.cooldowns, account.ID)
		}

		active := s.pruneLocked(account.ID, now)
		maxSlots := domain.TierMaxConcurrency(account.SubscriptionTier)
		if len(active) >= maxSlots {
			anyAtCapacity = true
			for _, entry := range active {
				if earliestExpiry.IsZero() || entry.expiresAt.Before(earliestExpiry) {
					earliestExpiry = entry.expiresAt
				}
			}
			continue
		}

		inflight := len(active)
		if chosenIdx < 0 || inflight < bestInFlight || (inflight == bestInFlight && candidateBetter(account, accounts[chosenIdx], pollingMode)) {
			chosenIdx = i
			bestInFlight = inflight
		}
	}

	if chosenIdx < 0 {
		if anyAtCapacity {
			s.leaseWaiters++
		}
		return -1, 0, anyAtCapacity, earliestExpiry, waitCh
	}

	s.nextLeaseToken++
	token = s.nextLeaseToken
	id := accounts[chosenIdx].ID
	s.leases[id] = append(s.leases[id], leaseEntry{token: token, expiresAt: now.Add(leaseTTL)})
	return chosenIdx, token, anyAtCapacity, earliestExpiry, waitCh
}

func candidateBetter(left, right domain.Account, pollingMode bool) bool {
	if pollingMode {
		// Preserve SQL ORDER BY last_used_at ASC, id ASC (earlier slice index wins).
		return false
	}
	if left.ConsecutiveErrorCount != right.ConsecutiveErrorCount {
		return left.ConsecutiveErrorCount < right.ConsecutiveErrorCount
	}
	if left.ErrorCount != right.ErrorCount {
		return left.ErrorCount < right.ErrorCount
	}
	leftUsed := accountUsedAt(left)
	rightUsed := accountUsedAt(right)
	if !leftUsed.Equal(rightUsed) {
		return leftUsed.Before(rightUsed)
	}
	return left.ID < right.ID
}

func (s *AccountService) acquireExcluding(ctx context.Context, excluded map[int64]struct{}) (*domain.Account, error) {
	accounts, err := s.db.GetActiveAccounts(ctx)
	if err != nil {
		return nil, err
	}
	accounts = s.orderAccountsForCallMode(ctx, accounts)
	refreshEnabled, refreshLead := s.tokenRefreshPolicy(ctx)
	defaultProxy := s.effectiveDefaultProxy(ctx)
	var lastErr error
	now := time.Now().UTC()
	for _, account := range accounts {
		if _, skip := excluded[account.ID]; skip {
			continue
		}
		if strings.TrimSpace(account.ProxyURL) == "" {
			account.ProxyURL = defaultProxy
		}
		if refreshEnabled && account.AutoRefreshEnabled && canRefreshAccount(account) && shouldRefreshAccount(account, refreshLead, now) {
			refreshed, err := s.RefreshAccount(ctx, account.ID)
			if err != nil {
				lastErr = err
				if hasCurrentFlowBearer(account, now) {
					return &account, nil
				}
				continue
			}
			if refreshed != nil && hasCurrentFlowBearer(*refreshed, now) {
				if strings.TrimSpace(refreshed.ProxyURL) == "" {
					refreshed.ProxyURL = defaultProxy
				}
				return refreshed, nil
			}
			continue
		}
		if hasCurrentFlowBearer(account, now) {
			return &account, nil
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("no active FlowMusic account with usable Bearer token; last refresh error: %w", lastErr)
	}
	return nil, fmt.Errorf("no active FlowMusic account with usable Bearer token")
}

func (s *AccountService) pruneLocked(id int64, now time.Time) []leaseEntry {
	entries := s.leases[id]
	if len(entries) == 0 {
		return nil
	}
	n := 0
	for _, entry := range entries {
		if entry.expiresAt.After(now) {
			entries[n] = entry
			n++
		}
	}
	if n == 0 {
		s.leases[id] = entries[:0]
		return nil
	}
	entries = entries[:n]
	s.leases[id] = entries
	return entries
}

func (s *AccountService) isLeased(id int64, now time.Time) bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return len(s.pruneLocked(id, now)) > 0
}

func (s *AccountService) releaseLeaseToken(id int64, token uint64) {
	s.leaseMu.Lock()
	entries := s.leases[id]
	removed := false
	for i, entry := range entries {
		if entry.token == token {
			last := len(entries) - 1
			entries[i] = entries[last]
			entries = entries[:last]
			removed = true
			break
		}
	}
	if removed {
		s.leases[id] = entries
		if s.leaseWaiters > 0 && s.leaseNotify != nil {
			close(s.leaseNotify)
			s.leaseNotify = make(chan struct{})
		}
	}
	s.leaseMu.Unlock()
}

func (s *AccountService) waitForLeaseEvent(ctx context.Context, waitCh <-chan struct{}, earliestExpiry time.Time, timerRef **time.Timer) error {
	defer func() {
		s.leaseMu.Lock()
		if s.leaseWaiters > 0 {
			s.leaseWaiters--
		}
		s.leaseMu.Unlock()
	}()
	waitDur := 200 * time.Millisecond
	if !earliestExpiry.IsZero() {
		if until := time.Until(earliestExpiry); until > 0 && until < waitDur {
			waitDur = until
		} else if until <= 0 {
			return nil
		}
	}
	timer := *timerRef
	if timer == nil {
		timer = time.NewTimer(waitDur)
		*timerRef = timer
	} else {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(waitDur)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waitCh:
		return nil
	case <-timer.C:
		return nil
	}
}

func (s *AccountService) tokenRefreshPolicy(ctx context.Context) (bool, time.Duration) {
	lead := s.cfg.TokenRefreshLead
	cfg, err := s.db.GetTokenRefreshConfigSnapshot(ctx)
	if err != nil || cfg == nil {
		return true, lead
	}
	if cfg.RefreshBeforeExpiryMs > 0 {
		lead = time.Duration(cfg.RefreshBeforeExpiryMs) * time.Second
	}
	return cfg.Enabled && cfg.ATAutoRefreshEnabled, lead
}

func (s *AccountService) isPollingCallMode(ctx context.Context) bool {
	cfg, err := s.db.GetCallLogicConfigSnapshot(ctx)
	return err != nil || cfg == nil || strings.EqualFold(strings.TrimSpace(cfg.CallMode), "polling")
}

func (s *AccountService) orderAccountsForCallMode(ctx context.Context, accounts []domain.Account) []domain.Account {
	if s.isPollingCallMode(ctx) {
		return accounts
	}
	sort.SliceStable(accounts, func(i, j int) bool {
		return candidateBetter(accounts[i], accounts[j], false)
	})
	return accounts
}

func accountUsedAt(account domain.Account) time.Time {
	if account.LastUsedAt == nil {
		return time.Time{}
	}
	return account.LastUsedAt.UTC()
}

func (s *AccountService) effectiveDefaultProxy(ctx context.Context) string {
	if cfg, err := s.db.GetProxyConfigSnapshot(ctx); err == nil && cfg != nil && cfg.ProxyEnabled {
		return strings.TrimSpace(cfg.ProxyURL)
	}
	return strings.TrimSpace(s.cfg.DefaultProxyURL)
}

func (s *AccountService) applyDefaultProxy(ctx context.Context, account *domain.Account) {
	if account == nil || strings.TrimSpace(account.ProxyURL) != "" {
		return
	}
	account.ProxyURL = s.effectiveDefaultProxy(ctx)
}

func (s *AccountService) refreshAccountByProtocol(ctx context.Context, account domain.Account) (domain.Account, error) {
	mode := strings.ToLower(strings.TrimSpace(account.ProtocolMode))
	switch mode {
	case "protocol", "cookie", "cookies":
		if strings.TrimSpace(account.Cookies) == "" {
			return account, fmt.Errorf("cookie protocol account has no google_cookies")
		}
		return s.client.RefreshFromCookies(ctx, account)
	case "bearer", "at", "access_token", "flow_bearer":
		return s.refreshAccountByAvailableCredentials(ctx, account)
	}
	return s.refreshAccountByAvailableCredentials(ctx, account)
}

func (s *AccountService) refreshAccountByAvailableCredentials(ctx context.Context, account domain.Account) (domain.Account, error) {
	if strings.TrimSpace(account.RefreshToken) != "" {
		refreshed, err := s.client.RefreshSupabase(ctx, account)
		if err == nil {
			return refreshed, nil
		}
		account = refreshed
		if strings.TrimSpace(account.ProviderToken) == "" && strings.TrimSpace(account.ProviderRefreshToken) == "" {
			return account, err
		}
	}
	if strings.TrimSpace(account.ProviderToken) != "" || strings.TrimSpace(account.ProviderRefreshToken) != "" {
		return s.refreshWithProviderCredentials(ctx, account)
	}
	if strings.TrimSpace(account.Cookies) != "" {
		return s.client.RefreshFromCookies(ctx, account)
	}
	return account, fmt.Errorf("account has no refresh_token, provider_token, or cookie protocol credentials")
}

func (s *AccountService) refreshWithProviderCredentials(ctx context.Context, account domain.Account) (domain.Account, error) {
	providerWasRefreshed := false
	if strings.TrimSpace(account.ProviderToken) == "" {
		refreshed, err := s.client.RefreshGoogleProviderToken(ctx, account)
		if err != nil {
			return account, fmt.Errorf("provider_refresh_token Google OAuth refresh failed: %w", err)
		}
		account = refreshed
		providerWasRefreshed = true
	}
	flowBearer, err := s.client.SaveGoogle(ctx, account)
	if err != nil && !providerWasRefreshed && strings.TrimSpace(account.ProviderRefreshToken) != "" && isAuthFailure(err) {
		refreshed, refreshErr := s.client.RefreshGoogleProviderToken(ctx, account)
		if refreshErr != nil {
			return account, fmt.Errorf("provider_token FlowMusic bearer update failed: %w; provider_refresh_token Google OAuth refresh failed: %v", err, refreshErr)
		}
		account = refreshed
		providerWasRefreshed = true
		flowBearer, err = s.client.SaveGoogle(ctx, account)
	}
	if err != nil {
		return account, fmt.Errorf("provider_token FlowMusic bearer update failed: %w", err)
	}
	if strings.TrimSpace(flowBearer) == "" {
		return account, fmt.Errorf("provider_token FlowMusic bearer update returned empty access_token")
	}
	account.FlowBearer = flowBearer
	account.AT = flowBearer
	account.AccessToken = flowBearer
	now := time.Now().UTC()
	account.LastRefreshAt = &now
	if providerWasRefreshed {
		account.LastRefreshResult = "provider_refresh_token_google_refresh_and_flow_bearer_success"
	} else {
		account.LastRefreshResult = "provider_token_flow_bearer_success"
	}
	return account, nil
}

func nullableTimeArg(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func hasCurrentFlowBearer(account domain.Account, now time.Time) bool {
	if strings.TrimSpace(firstNonEmpty(account.FlowBearer, account.AT)) == "" {
		return false
	}
	return account.ATExpires == nil || account.ATExpires.After(now)
}

func canRefreshAccount(account domain.Account) bool {
	mode := strings.ToLower(strings.TrimSpace(account.ProtocolMode))
	switch mode {
	case "protocol", "cookie", "cookies":
		return strings.TrimSpace(account.Cookies) != ""
	case "bearer", "at", "access_token", "flow_bearer":
		return hasRefreshCredentials(account)
	default:
		return hasRefreshCredentials(account)
	}
}

func hasRefreshCredentials(account domain.Account) bool {
	return strings.TrimSpace(account.RefreshToken) != "" ||
		strings.TrimSpace(account.ProviderToken) != "" ||
		strings.TrimSpace(account.ProviderRefreshToken) != "" ||
		strings.TrimSpace(account.Cookies) != ""
}

func shouldRefreshAccount(account domain.Account, lead time.Duration, now time.Time) bool {
	if strings.TrimSpace(firstNonEmpty(account.FlowBearer, account.AT)) == "" {
		return true
	}
	if account.ATExpires != nil {
		if account.ATExpires.Sub(now) <= lead {
			return true
		}
		if account.LastRefreshAt != nil {
			interval := time.Duration(account.RefreshIntervalMins) * time.Minute
			if interval <= 0 {
				interval = 60 * time.Minute
			}
			return now.Sub(*account.LastRefreshAt) >= interval
		}
		return false
	}
	interval := time.Duration(account.RefreshIntervalMins) * time.Minute
	if interval <= 0 {
		interval = 60 * time.Minute
	}
	return account.LastRefreshAt == nil || now.Sub(*account.LastRefreshAt) >= interval
}
