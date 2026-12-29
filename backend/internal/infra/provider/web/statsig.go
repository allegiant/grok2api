package web

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	domainegress "github.com/chenyme/grok2api/backend/internal/domain/egress"
	infraegress "github.com/chenyme/grok2api/backend/internal/infra/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/signerurl"
	"golang.org/x/net/html"
	"golang.org/x/sync/singleflight"
)

const (
	defaultStatsigSignerURL = "https://grok.wodf.de/sign"
	statsigCacheTTL         = time.Hour
	statsigCacheMaxEntries  = 4096
	statsigFailureTTL       = 15 * time.Second
	statsigMissingQuotaTTL  = 5 * time.Minute
	statsigMetaBodyLimit    = 4 << 20
	statsigResponseLimit    = 4 << 10
)

var errStatsigMetaMissing = errors.New("缺少 grok-site-verification")
var errStatsigFailureCached = errors.New("statsig failure cached")

type statsigCacheEntry struct {
	value     string
	expiresAt time.Time
}

type statsigFailureEntry struct {
	err        error
	until      time.Time
	quotaUntil time.Time
	reported   bool
}

// cachedStatsigError is a shared homepage or signer failure. Later callers
// reuse it until the window expires instead of fetching again.
type cachedStatsigError struct {
	err error
}

func (e *cachedStatsigError) Error() string {
	if e == nil || e.err == nil {
		return errStatsigFailureCached.Error()
	}
	return errStatsigFailureCached.Error() + ": " + e.err.Error()
}

func (e *cachedStatsigError) Unwrap() error { return errStatsigFailureCached }

// statsigBlockedError shares a retry delay across accounts. A missing page
// field does not mean the upstream rejected an egress node.
type statsigBlockedError struct {
	cause      error
	retryAfter time.Duration
}

func (e *statsigBlockedError) Error() string {
	if e == nil || e.cause == nil {
		return "Grok Web 签名暂不可用"
	}
	return "Grok Web 签名暂不可用: " + e.cause.Error()
}

func (e *statsigBlockedError) Unwrap() error {
	if e != nil && errors.Is(e.cause, errStatsigMetaMissing) {
		return provider.ErrWebQuotaMetadataMissing
	}
	return provider.ErrEgressBlocked
}

func (e *statsigBlockedError) RetryAfterDuration() time.Duration { return e.retryAfter }

type statsigSignResult struct {
	value  string
	source string
}

type statsigWarmTarget struct {
	method string
	target string
}

type statsigSigner struct {
	client           *http.Client
	fetchMeta        func(context.Context, string, string, *infraegress.Lease) (string, error)
	validateEndpoint func(context.Context, string) error
	now              func() time.Time
	mu               sync.Mutex
	entries          map[string]statsigCacheEntry
	failures         map[string]statsigFailureEntry
	refreshes        singleflight.Group
}

func newStatsigSigner() *statsigSigner {
	return &statsigSigner{
		client: &http.Client{
			Timeout:       12 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		},
		fetchMeta:        fetchStatsigMetaContent,
		validateEndpoint: validateStatsigSignerEndpoint,
		now:              time.Now,
		entries:          make(map[string]statsigCacheEntry),
		failures:         make(map[string]statsigFailureEntry),
	}
}

func (s *statsigSigner) Sign(ctx context.Context, baseURL, signerURL, token string, lease *infraegress.Lease, method, target string) (string, string, error) {
	key, path, err := statsigSignatureKey(baseURL, signerURL, method, target)
	if err != nil {
		return "", "", err
	}
	now := s.now().UTC()
	if value, ok := s.cached(key, now); ok {
		return value, "cache", nil
	}
	if failErr, ok := s.recentFailure(baseURL, signerURL, now); ok {
		return "", "", &cachedStatsigError{err: failErr}
	}
	value, err, _ := s.refreshes.Do(key, func() (any, error) {
		now := s.now().UTC()
		if cached, ok := s.cached(key, now); ok {
			return statsigSignResult{value: cached, source: "cache"}, nil
		}
		if failErr, ok := s.recentFailure(baseURL, signerURL, now); ok {
			return statsigSignResult{}, &cachedStatsigError{err: failErr}
		}
		fresh, refreshErr := s.freshSignature(ctx, baseURL, signerURL, token, lease, method, path)
		if refreshErr != nil {
			if !errors.Is(refreshErr, errStatsigMetaMissing) {
				if stale, ok := s.stale(key); ok {
					return statsigSignResult{value: stale, source: "stale"}, nil
				}
			}
			s.rememberFailure(statsigFailureKey(baseURL, signerURL), refreshErr)
			return statsigSignResult{}, refreshErr
		}
		s.clearFailure(statsigFailureKey(baseURL, signerURL))
		s.store(key, fresh, now.Add(statsigCacheTTL), now)
		return statsigSignResult{value: fresh, source: "refresh"}, nil
	})
	if err != nil {
		return "", "", err
	}
	result := value.(statsigSignResult)
	return result.value, result.source, nil
}

// Warm 使用一次 metaContent 请求预热多个常用签名键，避免按账号或按路径重复抓取首页。
func (s *statsigSigner) Warm(ctx context.Context, baseURL, signerURL, token string, lease *infraegress.Lease, targets []statsigWarmTarget) (int, error) {
	now := s.now().UTC()
	type pendingTarget struct {
		key    string
		method string
		path   string
	}
	pending := make([]pendingTarget, 0, len(targets))
	for _, target := range targets {
		key, path, err := statsigSignatureKey(baseURL, signerURL, target.method, target.target)
		if err != nil {
			return 0, err
		}
		if _, ok := s.cached(key, now); ok {
			continue
		}
		pending = append(pending, pendingTarget{key: key, method: target.method, path: path})
	}
	if len(pending) == 0 {
		return 0, nil
	}
	meta, err := s.fetchMeta(ctx, baseURL, token, lease)
	if err != nil {
		if errors.Is(err, errStatsigMetaMissing) {
			s.rememberFailure(statsigFailureKey(baseURL, signerURL), err)
		}
		return 0, err
	}
	warmed := 0
	for _, target := range pending {
		value, signErr := s.requestSignature(ctx, signerURL, target.method, target.path, meta)
		if signErr != nil {
			return warmed, signErr
		}
		s.store(target.key, value, now.Add(statsigCacheTTL), now)
		warmed++
	}
	s.clearFailure(statsigFailureKey(baseURL, signerURL))
	return warmed, nil
}

func (s *statsigSigner) freshSignature(ctx context.Context, baseURL, signerURL, token string, lease *infraegress.Lease, method, path string) (string, error) {
	meta, err := s.fetchMeta(ctx, baseURL, token, lease)
	if err != nil {
		return "", err
	}
	signature, err := s.requestSignature(ctx, signerURL, method, path, meta)
	if err == nil {
		return signature, nil
	}

	meta, refreshErr := s.fetchMeta(ctx, baseURL, token, lease)
	if refreshErr != nil {
		return "", fmt.Errorf("刷新 Statsig metaContent: %w", refreshErr)
	}
	signature, retryErr := s.requestSignature(ctx, signerURL, method, path, meta)
	if retryErr != nil {
		return "", fmt.Errorf("Statsig 签名失败: %w", retryErr)
	}
	return signature, nil
}

func (s *statsigSigner) Invalidate(baseURL, signerURL, method, target string) {
	key, _, err := statsigSignatureKey(baseURL, signerURL, method, target)
	if err != nil {
		return
	}
	s.mu.Lock()
	delete(s.entries, key)
	delete(s.failures, statsigFailureKey(baseURL, signerURL))
	s.mu.Unlock()
}

func (s *statsigSigner) Clear() {
	s.mu.Lock()
	clear(s.entries)
	clear(s.failures)
	s.mu.Unlock()
}

func (s *statsigSigner) cached(key string, now time.Time) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok || entry.value == "" || !now.Before(entry.expiresAt) {
		return "", false
	}
	return entry.value, true
}

func statsigFailureKey(baseURL, signerURL string) string {
	return strings.TrimRight(strings.TrimSpace(baseURL), "/") + "\x00" + strings.TrimSpace(signerURL)
}

func (s *statsigSigner) recentFailure(baseURL, signerURL string, now time.Time) (error, bool) {
	entry := s.failure(baseURL, signerURL)
	return entry.err, entry.err != nil && now.Before(entry.until)
}

func (s *statsigSigner) failure(baseURL, signerURL string) statsigFailureEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failures[statsigFailureKey(baseURL, signerURL)]
}

// claimFailureReport lets one caller log and record egress feedback for a
// shared signature failure. The other accounts only wait for the same window.
func (s *statsigSigner) claimFailureReport(baseURL, signerURL string) bool {
	if s == nil {
		return false
	}
	key := statsigFailureKey(baseURL, signerURL)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.failures[key]
	if !ok || entry.reported {
		return false
	}
	entry.reported = true
	s.failures[key] = entry
	return true
}

// Avoid having the whole account pool repeatedly fetch a page missing the
// same field. Interactive requests keep the shorter retry window.
func statsigQuotaDelay(cause error) time.Duration {
	if errors.Is(cause, errStatsigMetaMissing) {
		return statsigMissingQuotaTTL
	}
	return statsigFailureTTL
}

func (s *statsigSigner) rememberFailure(key string, cause error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failures == nil {
		s.failures = make(map[string]statsigFailureEntry)
	}
	now := s.now().UTC()
	for existingKey, entry := range s.failures {
		if !now.Before(entry.quotaUntil) {
			delete(s.failures, existingKey)
		}
	}
	s.failures[key] = statsigFailureEntry{err: cause, until: now.Add(statsigFailureTTL), quotaUntil: now.Add(statsigQuotaDelay(cause))}
}

func (s *statsigSigner) clearFailure(key string) {
	s.mu.Lock()
	delete(s.failures, key)
	s.mu.Unlock()
}

func (s *statsigSigner) stale(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	return entry.value, ok && validStatsigID(entry.value)
}

func (s *statsigSigner) store(key, value string, expiresAt, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for existingKey, entry := range s.entries {
		if !now.Before(entry.expiresAt) {
			delete(s.entries, existingKey)
		}
	}
	if len(s.entries) >= statsigCacheMaxEntries {
		oldestKey := ""
		var oldestExpiry time.Time
		for existingKey, entry := range s.entries {
			if oldestKey == "" || entry.expiresAt.Before(oldestExpiry) {
				oldestKey, oldestExpiry = existingKey, entry.expiresAt
			}
		}
		delete(s.entries, oldestKey)
	}
	s.entries[key] = statsigCacheEntry{value: value, expiresAt: expiresAt}
}

func statsigSignatureKey(baseURL, signerURL, method, target string) (string, string, error) {
	parsed, err := url.Parse(target)
	if err != nil {
		return "", "", fmt.Errorf("解析 Statsig 目标地址: %w", err)
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	method = strings.ToUpper(strings.TrimSpace(method))
	return strings.TrimRight(baseURL, "/") + "\x00" + strings.TrimSpace(signerURL) + "\x00" + method + "\x00" + path, path, nil
}

func (s *statsigSigner) requestSignature(ctx context.Context, endpoint, method, path, metaContent string) (string, error) {
	if err := s.validateEndpoint(ctx, endpoint); err != nil {
		return "", err
	}
	payload, _ := json.Marshal(map[string]any{
		"method": strings.ToUpper(strings.TrimSpace(method)),
		"path":   path,
		"environment": map[string]string{
			"metaContent": metaContent,
		},
	})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := s.client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, statsigResponseLimit+1))
	if err != nil {
		return "", err
	}
	if len(body) > statsigResponseLimit {
		return "", fmt.Errorf("签名响应超过安全上限")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("签名服务返回 %d", response.StatusCode)
	}
	var value struct {
		StatsigID string `json:"x-statsig-id"`
	}
	if json.Unmarshal(body, &value) != nil || !validStatsigID(value.StatsigID) {
		return "", fmt.Errorf("签名服务响应无效")
	}
	return value.StatsigID, nil
}

func validateStatsigSignerEndpoint(ctx context.Context, endpoint string) error {
	_ = ctx
	return signerurl.Validate(endpoint)
}

func fetchStatsigMetaContent(ctx context.Context, baseURL, token string, lease *infraegress.Lease) (string, error) {
	if lease == nil {
		return "", fmt.Errorf("Statsig 获取缺少出口租约")
	}
	return fetchStatsigMetaContentWithDo(ctx, baseURL, token, lease, lease.Do)
}

func fetchStatsigMetaContentWithDo(ctx context.Context, baseURL, token string, lease *infraegress.Lease, do func(*http.Request) (*http.Response, error)) (string, error) {
	if do == nil {
		return "", fmt.Errorf("Statsig 获取缺少出口租约")
	}
	index, err := fetchStatsigMetaResponse(ctx, baseURL, token, lease, "/index", do)
	if err != nil {
		return "", err
	}
	if index.statusCode >= 200 && index.statusCode < 300 {
		// A successful index response without the verification meta remains a hard
		// protocol failure. Falling back here would hide a changed upstream page.
		return index.verification("/index")
	}
	if index.statusCode != http.StatusNotFound {
		return "", statsigMetaStatusError("/index", index.statusCode)
	}
	if content, extractErr := extractStatsigMetaContent(index.body); extractErr == nil {
		return content, nil
	} else if !errors.Is(extractErr, errStatsigMetaMissing) {
		return "", extractErr
	}

	// /index currently returns a branded 404. Only that exact status with a
	// missing meta is allowed to fall back to the canonical root page.
	root, err := fetchStatsigMetaResponse(ctx, baseURL, token, lease, "/", do)
	if err != nil {
		return "", err
	}
	if root.statusCode < 200 || root.statusCode >= 300 {
		return "", statsigMetaStatusError("/", root.statusCode)
	}
	return root.verification("/")
}

type statsigMetaResponse struct {
	statusCode int
	body       []byte
}

func (r statsigMetaResponse) verification(path string) (string, error) {
	content, err := extractStatsigMetaContent(r.body)
	if err != nil {
		return "", fmt.Errorf("Grok %s (HTTP %d) %w", path, r.statusCode, err)
	}
	return content, nil
}

func fetchStatsigMetaResponse(ctx context.Context, baseURL, token string, lease *infraegress.Lease, path string, do func(*http.Request) (*http.Response, error)) (statsigMetaResponse, error) {
	requestCtx, cancel := context.WithTimeout(infraegress.WithPhysicalCallStage(ctx, "statsig_meta"), 15*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+path, nil)
	if err != nil {
		return statsigMetaResponse{}, err
	}
	request.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	request.Header.Set("Accept-Encoding", "gzip, deflate, br, zstd")
	request.Header.Set("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
	request.Header.Set("Cache-Control", "no-cache")
	request.Header.Set("Pragma", "no-cache")
	request.Header.Set("Sec-Fetch-Dest", "document")
	request.Header.Set("Sec-Fetch-Mode", "navigate")
	request.Header.Set("Sec-Fetch-Site", "same-origin")
	request.Header.Set("Upgrade-Insecure-Requests", "1")
	if lease != nil {
		request.Header.Set("User-Agent", lease.UserAgent)
		request.Header.Set("Cookie", infraegress.BuildSSOCookie(token, lease.CFCookies))
	}
	response, err := do(request)
	if err != nil {
		return statsigMetaResponse{}, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, statsigMetaBodyLimit+1))
	if err != nil {
		return statsigMetaResponse{}, err
	}
	if len(body) > statsigMetaBodyLimit {
		return statsigMetaResponse{}, statsigMetaOversizeError(path)
	}
	return statsigMetaResponse{statusCode: response.StatusCode, body: body}, nil
}

func statsigMetaStatusError(path string, statusCode int) error {
	if path == "/" {
		return fmt.Errorf("Grok 首页返回 %d", statusCode)
	}
	return fmt.Errorf("Grok index 返回 %d", statusCode)
}

func statsigMetaOversizeError(path string) error {
	if path == "/" {
		return fmt.Errorf("Grok 首页超过安全上限")
	}
	return fmt.Errorf("Grok index 超过安全上限")
}

func extractStatsigMetaContent(body []byte) (string, error) {
	tokenizer := html.NewTokenizer(bytes.NewReader(body))
	for {
		switch tokenizer.Next() {
		case html.ErrorToken:
			if tokenizer.Err() == io.EOF {
				return "", errStatsigMetaMissing
			}
			return "", tokenizer.Err()
		case html.StartTagToken, html.SelfClosingTagToken:
			name, hasAttrs := tokenizer.TagName()
			if !strings.EqualFold(string(name), "meta") || !hasAttrs {
				continue
			}
			metaName := ""
			content := ""
			for {
				key, value, more := tokenizer.TagAttr()
				switch strings.ToLower(string(key)) {
				case "name":
					metaName = normalizeStatsigMetaName(string(value))
				case "content":
					content = strings.TrimSpace(string(value))
				}
				if !more {
					break
				}
			}
			if metaName == "grok-site-verification" && content != "" {
				return content, nil
			}
		}
	}
}

func normalizeStatsigMetaName(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	return strings.NewReplacer("‐", "-", "‑", "-", "‒", "-", "–", "-", "—", "-", "―", "-").Replace(value)
}

func validStatsigID(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	decoded, err := base64.RawStdEncoding.DecodeString(value)
	if err != nil {
		decoded, err = base64.StdEncoding.DecodeString(value)
	}
	return err == nil && len(decoded) == 70
}

func (a *Adapter) applySignedStatsig(ctx context.Context, request *http.Request, token string, lease *infraegress.Lease) error {
	if request == nil {
		return nil
	}
	cfg := a.config()
	request.Header.Del("x-statsig-id")
	if cfg.StatsigMode == "manual" {
		if value := strings.TrimSpace(cfg.StatsigManualValue); validStatsigID(value) {
			request.Header.Set("x-statsig-id", value)
		}
		return nil
	}
	if a.statsig == nil {
		return nil
	}
	value, source, err := a.statsig.Sign(ctx, cfg.BaseURL, cfg.StatsigSignerURL, token, lease, request.Method, request.URL.String())
	if err == nil {
		request.Header.Set("x-statsig-id", value)
		if source == "refresh" {
			a.log().Info("web_statsig_refreshed", "method", request.Method, "path", request.URL.EscapedPath())
		} else if source == "stale" {
			a.log().Warn("web_statsig_refresh_failed_using_stale", "method", request.Method, "path", request.URL.EscapedPath())
		}
		return nil
	}
	a.noteStatsigFailure(ctx, lease, request, err)
	return err
}

// cachedStatsigBlock reports a signature failure that is already known, before
// a quota refresh acquires an egress lease or contacts the homepage again.
func (a *Adapter) cachedStatsigBlock(cfg Config, endpoint string) error {
	if a == nil || a.statsig == nil || cfg.StatsigMode == "manual" {
		return nil
	}
	now := a.statsig.now().UTC()
	entry := a.statsig.failure(cfg.BaseURL, cfg.StatsigSignerURL)
	if entry.err == nil || !now.Before(entry.quotaUntil) {
		return nil
	}
	if errors.Is(entry.err, errStatsigMetaMissing) {
		// Missing metadata prevents renewal, not use of an unexpired signature
		// for this exact endpoint. Sign checks it again after lease acquisition.
		key, _, err := statsigSignatureKey(cfg.BaseURL, cfg.StatsigSignerURL, http.MethodPost, endpoint)
		if err == nil {
			if _, ok := a.statsig.cached(key, now); ok {
				return nil
			}
		}
	}
	return newStatsigBlockedError(entry.err, entry.quotaUntil.Sub(now))
}

func statsigQuotaError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, provider.ErrEgressBlocked) || errors.Is(err, provider.ErrWebQuotaMetadataMissing) {
		return err
	}
	var cached *cachedStatsigError
	if errors.As(err, &cached) && cached.err != nil {
		err = cached.err
	}
	return newStatsigBlockedError(err, statsigQuotaDelay(err))
}

func newStatsigBlockedError(cause error, remaining time.Duration) error {
	if remaining < time.Second {
		remaining = time.Second
	}
	spread := remaining
	if spread > statsigFailureTTL {
		spread = statsigFailureTTL
	}
	return &statsigBlockedError{cause: cause, retryAfter: remaining + time.Duration(rand.Int64N(int64(spread)+1))}
}

func (a *Adapter) noteStatsigFailure(ctx context.Context, lease *infraegress.Lease, request *http.Request, err error) {
	// A cached failure may have originated on a different lease.
	if a == nil || a.statsig == nil || err == nil || request == nil || errors.Is(err, errStatsigFailureCached) {
		return
	}
	cfg := a.config()
	if !a.statsig.claimFailureReport(cfg.BaseURL, cfg.StatsigSignerURL) {
		return
	}
	a.log().Warn("web_statsig_fetch_failed", "method", request.Method, "path", request.URL.EscapedPath(), "error", err)
	if a.egress == nil || lease == nil {
		return
	}
	status, transportErr := statsigFailureFeedback(err)
	if status == 0 && transportErr == nil {
		return
	}
	a.egress.Feedback(context.WithoutCancel(ctx), lease.NodeID, status, transportErr)
}

// statsigFailureFeedback maps a homepage or signer rejection onto egress
// feedback. A 403 is anti-bot state; connection and certificate failures stay
// transport errors so a fixed node can cool down.
func statsigFailureFeedback(err error) (int, error) {
	// A page missing expected metadata is still a completed HTTP exchange.
	// Keep the quota error, without cooling the node or scheduling a probe.
	if err == nil || errors.Is(err, errStatsigMetaMissing) {
		return 0, nil
	}
	if strings.Contains(err.Error(), "返回 403") {
		return http.StatusForbidden, nil
	}
	return 0, err
}

// WarmStatsig 只使用一个 Web 账号和一个出口租约预热共享签名，不会逐账号访问上游。
func (a *Adapter) WarmStatsig(ctx context.Context, credential account.Credential) (int, error) {
	cfg := a.config()
	if cfg.StatsigMode == "manual" {
		if !validStatsigID(strings.TrimSpace(cfg.StatsigManualValue)) {
			return 0, fmt.Errorf("手动 Statsig 配置无效")
		}
		return 0, nil
	}
	if a.statsig == nil {
		return 0, fmt.Errorf("Statsig 签名器未初始化")
	}
	token, err := a.cipher.Decrypt(credential.EncryptedAccessToken)
	if err != nil {
		return 0, err
	}
	lease, err := a.egress.AcquireCredential(ctx, domainegress.ScopeWeb, credential)
	if err != nil {
		return 0, err
	}
	defer lease.Release()
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	return a.statsig.Warm(ctx, cfg.BaseURL, cfg.StatsigSignerURL, token, lease, []statsigWarmTarget{
		{method: http.MethodPost, target: baseURL + "/rest/app-chat/conversations/new"},
		{method: http.MethodPost, target: baseURL + "/rest/rate-limits"},
		{method: http.MethodPost, target: baseURL + "/rest/media/post/create"},
	})
}

func (a *Adapter) invalidateSignedStatsig(method, target string) bool {
	cfg := a.config()
	if cfg.StatsigMode == "url" && a.statsig != nil {
		a.statsig.Invalidate(cfg.BaseURL, cfg.StatsigSignerURL, method, target)
		if parsed, err := url.Parse(target); err == nil {
			a.log().Info("web_statsig_invalidated", "method", method, "path", parsed.EscapedPath())
		}
		return true
	}
	return false
}
