package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/singleflight"

	"github.com/yym68686/oaix/internal/admindiag"
	"github.com/yym68686/oaix/internal/agentidentity"
	"github.com/yym68686/oaix/internal/agentidentitytask"
	"github.com/yym68686/oaix/internal/codexticket"
	"github.com/yym68686/oaix/internal/config"
	"github.com/yym68686/oaix/internal/egress"
	"github.com/yym68686/oaix/internal/importpayload"
	"github.com/yym68686/oaix/internal/logs"
	"github.com/yym68686/oaix/internal/oauth"
	"github.com/yym68686/oaix/internal/proxy"
	"github.com/yym68686/oaix/internal/store"
	"github.com/yym68686/oaix/internal/tokens"
)

type App struct {
	adminRecorder          *admindiag.Recorder
	egressRecorder         *egress.Recorder
	egressExporter         *egress.OTLPExporter
	cfg                    config.Config
	logger                 *slog.Logger
	store                  *store.Store
	tokens                 *tokens.Manager
	logs                   *logs.Writer
	proxy                  *proxy.Pipeline
	quota                  *adminQuotaService
	recovery               *quotaRecoveryWorker
	quotaJobs              *quotaRefreshRegistry
	oauth                  *openAIOAuthSessionStore
	modelCatalog           *officialModelsCatalog
	probeDoer              agentidentity.RequestDoer
	probeIdentityStore     agentIdentityProbeCredentialStore
	agentIdentityTaskMu    sync.Mutex
	agentIdentityTasks     *agentidentitytask.Coordinator
	webDir                 string
	started                time.Time
	authKeys               []string
	httpRoutes             *httpRouteMetrics
	capabilityQuotaRefresh singleflight.Group
}

const importRedactedCredentialCountKey = "_redacted_credential_count"

type adminImportItem struct {
	ID                         int64      `json:"id"`
	JobID                      int64      `json:"job_id"`
	ItemIndex                  int        `json:"item_index"`
	Status                     string     `json:"status"`
	TokenID                    *int64     `json:"token_id,omitempty"`
	Action                     *string    `json:"action,omitempty"`
	ErrorMessage               *string    `json:"error_message,omitempty"`
	ValidationMS               *int       `json:"validation_ms,omitempty"`
	PublishMS                  *int       `json:"publish_ms,omitempty"`
	ValidationStarted          *time.Time `json:"validation_started_at,omitempty"`
	ValidationFinished         *time.Time `json:"validation_finished_at,omitempty"`
	PublishedAt                *time.Time `json:"published_at,omitempty"`
	MatchedExistingTokenID     *int64     `json:"matched_existing_token_id,omitempty"`
	PublishAttempted           bool       `json:"publish_attempted"`
	PublishSkippedReason       *string    `json:"publish_skipped_reason,omitempty"`
	Reactivated                bool       `json:"reactivated"`
	PreviousIsActive           *bool      `json:"previous_is_active,omitempty"`
	NextIsActive               *bool      `json:"next_is_active,omitempty"`
	PreviousDisabledAt         *time.Time `json:"previous_disabled_at,omitempty"`
	NextDisabledAt             *time.Time `json:"next_disabled_at,omitempty"`
	RefreshErrorCode           *string    `json:"refresh_error_code,omitempty"`
	RefreshErrorMessageExcerpt *string    `json:"refresh_error_message_excerpt,omitempty"`
	CreatedAt                  time.Time  `json:"created_at"`
	UpdatedAt                  time.Time  `json:"updated_at"`
}

type tokenBatchPayload struct {
	Action           string  `json:"action"`
	TokenIDs         []int64 `json:"token_ids"`
	AllFiltered      bool    `json:"all_filtered"`
	ExcludedTokenIDs []int64 `json:"excluded_token_ids"`
	Active           *bool   `json:"active"`
	ClearCooldown    bool    `json:"clear_cooldown"`
	PlanType         string  `json:"plan_type"`
	Remark           string  `json:"remark"`
	Model            string  `json:"model"`
}

func NewApp(cfg config.Config, logger *slog.Logger, store *store.Store, tokenManager *tokens.Manager, logWriter *logs.Writer, pipeline *proxy.Pipeline) *App {
	app := &App{
		cfg:                cfg,
		logger:             logger,
		store:              store,
		tokens:             tokenManager,
		logs:               logWriter,
		proxy:              pipeline,
		quota:              newAdminQuotaService(cfg, store, logger),
		quotaJobs:          newQuotaRefreshRegistry(),
		oauth:              newOpenAIOAuthSessionStore(),
		modelCatalog:       newOfficialModelsCatalog(),
		probeIdentityStore: store,
		webDir:             filepath.Join("oaix_gateway", "web"),
		started:            time.Now().UTC(),
		authKeys:           cfg.Auth.ServiceAPIKeys,
		httpRoutes:         newHTTPRouteMetrics(),
	}
	if store != nil {
		app.adminRecorder = store.AdminRecorder()
	}
	if pipeline != nil {
		app.egressRecorder = app.newEgressRecorder()
		pipeline.SetEgressRecorder(app.egressRecorder)
		app.agentIdentityTasks = pipeline.AgentIdentityTaskCoordinator()
	}
	if app.quota != nil {
		app.quota.app = app
	}
	if tokenManager != nil {
		tokenManager.SetReadyTransitionHandler(app.syncSub2APIReadyTransitions)
		tokenManager.SetCapabilityResolver(func(ctx context.Context, ownerUserID int64, waitForRefresh bool) error {
			_, _, err := app.resolveOfficialModelsCatalog(ctx, ownerUserID, app.catalogVersion(), waitForRefresh)
			return err
		})
	}
	app.recovery = newQuotaRecoveryWorker(app)
	return app
}

func (a *App) SetProbeRequestDoer(doer agentidentity.RequestDoer) {
	if a == nil || doer == nil {
		return
	}
	a.probeDoer = doer
}

func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	a.registerProxyRoutes(mux)
	mux.HandleFunc("GET /", a.index)
	mux.HandleFunc("GET /auth/callback", a.openAIOAuthCallback)
	mux.Handle("GET /assets/", a.assets())
	mux.HandleFunc("GET /livez", a.livez)
	mux.HandleFunc("GET /healthz", a.healthz)
	mux.HandleFunc("GET /metrics", a.metrics)
	mux.HandleFunc("GET /admin/query-observability", a.requireAuth(a.getAdminObservability))
	mux.HandleFunc("POST /admin/query-observability", a.requireAuth(a.updateAdminObservability))
	mux.HandleFunc("GET /admin/query-observations", a.requireAuth(a.getAdminObservations))
	mux.HandleFunc("GET /admin/egress-observability", a.requireAuth(a.getEgressObservability))
	mux.HandleFunc("POST /admin/egress-observability", a.requireAuth(a.updateEgressObservability))
	mux.HandleFunc("GET /admin/egress-observations", a.requireAuth(a.getEgressObservations))
	a.registerUserAPIRoutes(mux)
	a.registerPlatformAdminAPIRoutes(mux)
	a.registerSub2APIImportRoutes(mux)
	a.registerSub2APIQueryRoutes(mux)
	mux.HandleFunc("GET /admin/codex-tickets", a.requireAuth(a.getCodexTickets))
	mux.HandleFunc("POST /admin/codex-tickets", a.requireAuth(a.updateCodexTickets))
	mux.HandleFunc("GET /admin/token-selection", a.requireAuth(a.tokenSelection))
	mux.HandleFunc("POST /admin/token-selection", a.requireAuth(a.updateTokenSelection))
	mux.HandleFunc("GET /admin/ordinary-429-cooldown", a.requireAuth(a.getOrdinary429Cooldown))
	mux.HandleFunc("POST /admin/ordinary-429-cooldown", a.requireAuth(a.updateOrdinary429Cooldown))
	mux.HandleFunc("DELETE /admin/ordinary-429-cooldown", a.requireAuth(a.resetOrdinary429Cooldown))
	mux.HandleFunc("GET /admin/gpt6-astra-long-context-pricing", a.requireAuth(a.getGPT6AstraLongContextPricing))
	mux.HandleFunc("POST /admin/gpt6-astra-long-context-pricing", a.requireAuth(a.updateGPT6AstraLongContextPricing))
	mux.HandleFunc("DELETE /admin/gpt6-astra-long-context-pricing", a.requireAuth(a.resetGPT6AstraLongContextPricing))
	mux.HandleFunc("GET /admin/token-models", a.requireAuth(a.getAdminTokenModelAccess))
	mux.HandleFunc("POST /admin/token-models", a.requireAuth(a.updateAdminTokenModelAccess))
	mux.HandleFunc("DELETE /admin/token-models", a.requireAuth(a.deleteAdminTokenModelAccess))
	mux.HandleFunc("GET /admin/tokens", a.requireAuth(a.listTokens))
	mux.HandleFunc("POST /admin/tokens/batch", a.requireAuth(a.batchTokens))
	mux.HandleFunc("GET /admin/tokens/costs", a.requireAuth(a.listTokenCosts))
	mux.HandleFunc("GET /admin/tokens/{token_id}", a.requireAuth(a.getToken))
	mux.HandleFunc("GET /admin/token-refresh-tokens/{token_id}", a.requireAuth(a.getTokenRefreshToken))
	mux.HandleFunc("GET /admin/tokens/quota", a.requireAuth(a.listTokenQuota))
	mux.HandleFunc("GET /admin/token-quota-reset-credits/{token_id}", a.requireAuth(a.getTokenQuotaResetCredits))
	mux.HandleFunc("POST /admin/token-quota-reset/{token_id}", a.requireAuth(a.resetTokenQuotaCredit))
	mux.HandleFunc("POST /admin/tokens/import", a.requireAuth(a.importTokens))
	mux.HandleFunc("POST /admin/oauth/openai/start", a.requireAuth(a.startOpenAIOAuth))
	mux.HandleFunc("POST /admin/oauth/openai/exchange", a.requireAuth(a.exchangeOpenAIOAuth))
	mux.HandleFunc("GET /admin/tokens/import-batches", a.requireAuth(a.listImportBatches))
	mux.HandleFunc("GET /admin/tokens/import-jobs/{job_id}", a.requireAuth(a.getImportJob))
	mux.HandleFunc("POST /admin/tokens/import-jobs/{job_id}/cancel", a.requireAuth(a.cancelImportJob))
	mux.HandleFunc("DELETE /admin/tokens/import-jobs/{job_id}", a.requireAuth(a.deleteImportJob))
	mux.HandleFunc("POST /admin/tokens/{token_id}/activation", a.requireAuth(a.updateTokenActivation))
	mux.HandleFunc("POST /admin/tokens/{token_id}/remark", a.requireAuth(a.updateTokenRemark))
	mux.HandleFunc("POST /admin/tokens/{token_id}/probe", a.requireAuth(a.probeToken))
	mux.HandleFunc("DELETE /admin/tokens/{token_id}", a.requireAuth(a.deleteToken))
	mux.HandleFunc("GET /admin/requests", a.serveSPAOnNavigation(a.requireAuth(a.listRequests)))
	mux.HandleFunc("GET /admin/analytics", a.requireAuth(a.analytics))
	mux.HandleFunc("GET /admin/runtime", a.requireAuth(a.runtime))
	mux.HandleFunc("GET /admin/settings", a.requireAuth(a.listSettings))
	mux.HandleFunc("POST /admin/settings/{key}", a.requireAuth(a.updateSetting))
	a.registerAdminAPIRoutes(mux)
	mux.HandleFunc("GET /v1/models", a.requireAuth(a.models))
	mux.HandleFunc("POST /v1/responses", a.requireAuth(a.responses))
	mux.HandleFunc("POST /v1/alpha/search", a.requireAuth(a.alphaSearch))
	mux.HandleFunc("GET /v1/responses/{response_id}", a.requireAuth(a.getResponse))
	mux.HandleFunc("DELETE /v1/responses/{response_id}", a.requireAuth(a.deleteResponse))
	mux.HandleFunc("POST /v1/responses/{response_id}/cancel", a.requireAuth(a.cancelResponse))
	mux.HandleFunc("POST /v1/responses/compact", a.requireAuth(a.responsesCompact))
	mux.HandleFunc("POST /v1/chat/completions", a.requireAuth(a.chatCompletions))
	mux.HandleFunc("POST /v1/images/generations", a.requireAuth(a.imagesGenerations))
	mux.HandleFunc("POST /v1/images/edits", a.requireAuth(a.imagesEdits))
	return a.observeHTTP(a.recoverer(a.cors(mux)))
}

func (a *App) assets() http.Handler {
	files := http.StripPrefix("/assets/", http.FileServer(http.Dir(a.webDir)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Fixed asset paths can be served by old and new pods during a rolling
		// deployment. Shared caches must not bind a new query-version key to the
		// previous pod's bytes; browsers may store the response and revalidate it.
		w.Header().Set("Cache-Control", "private, no-cache")
		files.ServeHTTP(w, r)
	})
}

func (a *App) index(w http.ResponseWriter, r *http.Request) {
	path := filepath.Join(a.webDir, "index.html")
	data, err := os.ReadFile(path)
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<!doctype html><title>oaix</title><h1>oaix gateway</h1>")
		return
	}
	html := string(data)
	html = strings.ReplaceAll(html, "/assets/styles.css", "/assets/styles.css?v="+a.webAssetVersion("styles.css"))
	html = strings.ReplaceAll(html, "/assets/src/main.js", "/assets/src/main.js?v="+a.webAssetVersion(filepath.Join("src", "main.js")))
	hash, versionTime := a.webBundleVersion()
	html = strings.ReplaceAll(html, "__OAIX_WEB_VERSION_HASH__", hash)
	html = strings.ReplaceAll(html, "__OAIX_WEB_VERSION_TIME__", versionTime)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=60, stale-while-revalidate=300")
	_, _ = io.WriteString(w, html)
}

// serveSPAOnNavigation lets a path serve both the single-page app and a JSON
// API. "/admin/requests" is one of the app's own routes, so a browser landing
// there directly (refresh, bookmark, shared link) must get the app shell rather
// than the API's auth error. Only document navigations take that branch; API
// clients never ask for HTML.
func (a *App) serveSPAOnNavigation(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if isDocumentNavigation(r) {
			a.index(w, r)
			return
		}
		next(w, r)
	}
}

func isDocumentNavigation(r *http.Request) bool {
	if r.Header.Get("Sec-Fetch-Dest") == "document" {
		return true
	}
	// Browsers that omit Sec-Fetch-* still ask for HTML; JSON clients never do.
	return strings.Contains(r.Header.Get("Accept"), "text/html")
}

func (a *App) webAssetVersion(rel string) string {
	data, err := os.ReadFile(filepath.Join(a.webDir, rel))
	if err != nil {
		return "missing"
	}
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum[:6])
}

func (a *App) webBundleVersion() (string, string) {
	digest := sha256.New()
	var newest time.Time
	_ = filepath.WalkDir(a.webDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext != ".html" && ext != ".css" && ext != ".js" {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr == nil {
			_, _ = digest.Write(data)
		}
		if info, statErr := entry.Info(); statErr == nil && info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	hash := fmt.Sprintf("%x", digest.Sum(nil)[:6])
	if newest.IsZero() {
		return hash, "-"
	}
	return hash, newest.UTC().In(time.FixedZone("UTC+8", 8*60*60)).Format("2006-01-02 15:04:05 UTC+8")
}

func (a *App) livez(w http.ResponseWriter, r *http.Request) {
	recoveryStats := quotaRecoveryStats{}
	if a.recovery != nil {
		recoveryStats = a.recovery.Stats()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                   true,
		"uptime_seconds":       int(time.Since(a.started).Seconds()),
		"token_pool":           a.tokens.Stats(),
		"request_log":          a.logs.Stats(),
		"quota_recovery":       recoveryStats,
		"egress_observability": a.egressRecorder.Stats(),
	})
}

func (a *App) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	counts, err := a.store.TokenCounts(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":       false,
			"degraded": true,
			"error":    err.Error(),
		})
		return
	}
	ok := counts.Available > 0
	status := http.StatusOK
	if !ok {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{
		"ok":                    ok,
		"degraded":              !ok,
		"counts":                counts,
		"upstream":              a.cfg.Upstream.ResponsesURL,
		"service_key_protected": len(a.authKeys) > 0,
		"token_pool":            a.tokens.Stats(),
	})
}

func (a *App) metrics(w http.ResponseWriter, r *http.Request) {
	tokenStats := a.tokens.Stats()
	logStats := a.logs.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	a.writeEgressMetrics(w)
	a.writeAdminMetrics(w)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_ready_tokens Ready tokens in the current snapshot.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_ready_tokens gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_token_ready_tokens %d\n", tokenStats.ReadyTokens)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_active_streams Active streams tracked by the gateway.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_active_streams gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_token_active_streams %d\n", tokenStats.ActiveStreams)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_snapshot_age_ms Age of the token snapshot in milliseconds.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_snapshot_age_ms gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_token_snapshot_age_ms %d\n", tokenStats.AgeMs)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_selector_misses_total Token selector misses.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_selector_misses_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_selector_misses_total %d\n", a.tokens.SelectorMisses())
	claimCounters := tokenStats.Claims
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_claims_total Token claims created by the scheduler.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_claims_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_claims_total %d\n", claimCounters.ClaimsTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_claim_releases_total Token claims released by the scheduler.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_claim_releases_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_claim_releases_total %d\n", claimCounters.ReleasesTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_claim_denied_over_cap_total Token claim attempts rejected because active streams reached the configured cap.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_claim_denied_over_cap_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_claim_denied_over_cap_total %d\n", claimCounters.DeniedOverCapTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_claim_denied_no_token_total Token claim attempts that ended with no available token.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_claim_denied_no_token_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_claim_denied_no_token_total %d\n", claimCounters.DeniedNoTokenTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_snapshot_active_streams Active streams by scheduler snapshot scope.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_snapshot_active_streams gauge\n")
	for _, snapshot := range a.tokens.SnapshotDiagnostics(-1) {
		ownerID := ""
		if snapshot.OwnerUserID != nil {
			ownerID = strconv.FormatInt(*snapshot.OwnerUserID, 10)
		}
		_, _ = fmt.Fprintf(w, "oaix_token_snapshot_active_streams{scope=\"%s\",owner_user_id=\"%s\"} %d\n", prometheusLabel(snapshot.Scope), prometheusLabel(ownerID), snapshot.ActiveStreams)
	}
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_active_streams_by_token Active streams for currently active tokens, grouped by scheduler snapshot scope.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_active_streams_by_token gauge\n")
	for _, token := range a.tokens.ActiveTokenDiagnostics(200) {
		if token.ActiveStreams <= 0 {
			continue
		}
		plan := ""
		if token.PlanType != nil {
			plan = *token.PlanType
		}
		_, _ = fmt.Fprintf(w, "oaix_token_active_streams_by_token{token_id=\"%d\",owner_user_id=\"%d\",snapshot_scope=\"%s\",plan=\"%s\"} %d\n", token.TokenID, token.OwnerUserID, prometheusLabel(token.SnapshotScope), prometheusLabel(plan), token.ActiveStreams)
	}
	_, _ = fmt.Fprintf(w, "# HELP oaix_token_state_commit_failures_total Token runtime state commit failures after retry.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_token_state_commit_failures_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_token_state_commit_failures_total %d\n", a.proxy.StateCommitFailures())
	recoveryStats := quotaRecoveryStats{}
	if a.recovery != nil {
		recoveryStats = a.recovery.Stats()
	}
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_candidates Cooling usage-limit tokens currently eligible for reconciliation.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_candidates gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_candidates %d\n", recoveryStats.Candidates)
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_scans_total Automatic quota recovery scans.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_scans_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_scans_total %d\n", recoveryStats.Scans)
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_quota_checks_total Upstream quota checks made by automatic recovery.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_quota_checks_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_quota_checks_total{outcome=\"checked\"} %d\n", recoveryStats.QuotaChecks)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_quota_checks_total{outcome=\"error\"} %d\n", recoveryStats.QuotaCheckErrors)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_quota_checks_total{outcome=\"capacity_positive\"} %d\n", recoveryStats.CapacityPositive)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_quota_checks_total{outcome=\"quota_error_probe\"} %d\n", recoveryStats.QuotaErrorProbes)
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_check_errors_total Automatic quota recovery check failures by fixed reason.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_check_errors_total counter\n")
	for _, reason := range quotaRecoveryCheckErrorReasons {
		_, _ = fmt.Fprintf(w, "oaix_quota_recovery_check_errors_total{reason=\"%s\"} %d\n", reason, recoveryStats.QuotaCheckErrorsByReason[string(reason)])
	}
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_fresh_quota_error_skips_total Automatic recovery decisions skipped because a fresh quota snapshot contained an error.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_fresh_quota_error_skips_total counter\n")
	for _, reason := range quotaRecoveryCheckErrorReasons {
		_, _ = fmt.Fprintf(w, "oaix_quota_recovery_fresh_quota_error_skips_total{reason=\"%s\"} %d\n", reason, recoveryStats.FreshQuotaErrorSkipsByReason[string(reason)])
	}
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_probes_total Automatic recovery probes by outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_probes_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"started\"} %d\n", recoveryStats.ProbesStarted)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"completed\"} %d\n", recoveryStats.ProbeCompleted)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"reactivated\"} %d\n", recoveryStats.Reactivated)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"usage_limited\"} %d\n", recoveryStats.UsageLimited)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"disabled\"} %d\n", recoveryStats.Disabled)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"inconclusive\"} %d\n", recoveryStats.Inconclusive)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"state_conflict\"} %d\n", recoveryStats.StateConflicts)
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_probes_total{outcome=\"persistence_error\"} %d\n", recoveryStats.PersistenceErrors)
	_, _ = fmt.Fprintf(w, "# HELP oaix_quota_recovery_last_scan_unixtime Unix timestamp of the latest automatic recovery scan.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_quota_recovery_last_scan_unixtime gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_quota_recovery_last_scan_unixtime %d\n", recoveryStats.LastScanUnix)
	_, _ = fmt.Fprintf(w, "# HELP oaix_request_log_queue_depth Request log writer queue depth.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_request_log_queue_depth gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_request_log_queue_depth %d\n", logStats.Queued)
	_, _ = fmt.Fprintf(w, "# HELP oaix_request_log_written_total Request log rows written by the async writer.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_request_log_written_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_request_log_written_total %d\n", logStats.Written)
	_, _ = fmt.Fprintf(w, "# HELP oaix_request_log_dropped_total Request log rows dropped after fallback failed.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_request_log_dropped_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_request_log_dropped_total %d\n", logStats.Dropped)
	_, _ = fmt.Fprintf(w, "# HELP oaix_request_log_outbox_writes_total Request log rows written to outbox fallback.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_request_log_outbox_writes_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_request_log_outbox_writes_total %d\n", logStats.OutboxWrites)
	upstreamStats := a.proxy.TransportStats()
	_, _ = fmt.Fprintf(w, "# HELP oaix_upstream_requests_total Upstream requests issued.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_upstream_requests_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_upstream_requests_total %d\n", upstreamStats.RequestsTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_upstream_errors_total Upstream transport errors.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_upstream_errors_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_upstream_errors_total %d\n", upstreamStats.ErrorsTotal)
	_, _ = fmt.Fprintf(w, "# HELP oaix_upstream_active_requests Active upstream requests.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_upstream_active_requests gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_upstream_active_requests %d\n", upstreamStats.Active)
	a.writeRouteObservabilityMetrics(w, r.Context())
	dbStats := a.store.PoolStats()
	_, _ = fmt.Fprintf(w, "# HELP oaix_db_pool_acquired_conns Acquired database connections.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_db_pool_acquired_conns gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_db_pool_acquired_conns %d\n", dbStats.AcquiredConns)
	_, _ = fmt.Fprintf(w, "# HELP oaix_db_pool_idle_conns Idle database connections.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_db_pool_idle_conns gauge\n")
	_, _ = fmt.Fprintf(w, "oaix_db_pool_idle_conns %d\n", dbStats.IdleConns)
	_, _ = fmt.Fprintf(w, "# HELP oaix_db_pool_acquire_count_total Database pool acquire count.\n")
	_, _ = fmt.Fprintf(w, "# TYPE oaix_db_pool_acquire_count_total counter\n")
	_, _ = fmt.Fprintf(w, "oaix_db_pool_acquire_count_total %d\n", dbStats.AcquireCount)
	a.writeHTTPRouteMetrics(w)
}

func (a *App) writeRouteObservabilityMetrics(w io.Writer, parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	since := time.Now().UTC().Add(-time.Hour)
	if rows, err := a.store.GatewayAttemptMetrics(ctx, since); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_gateway_attempt_total Gateway token attempts in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_gateway_attempt_total counter\n")
		writeMetricRows(w, "oaix_gateway_attempt_total", rows)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_gateway_attempt_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
	if rows, err := a.store.TokenStateMetrics(ctx, since, "disabled"); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_token_disabled_total Token disable events in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_token_disabled_total counter\n")
		writeMetricRows(w, "oaix_token_disabled_total", rows)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_token_disabled_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
	if rows, err := a.store.TokenStateMetrics(ctx, since, "cooldown"); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_token_cooldown_total Token cooldown events in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_token_cooldown_total counter\n")
		writeMetricRows(w, "oaix_token_cooldown_total", rows)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_token_cooldown_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
	if rows, err := a.store.NoAvailableTokenMetrics(ctx, since); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_no_available_token_total No-token gateway attempts in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_no_available_token_total counter\n")
		writeMetricRows(w, "oaix_no_available_token_total", rows)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_no_available_token_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
	if rows, err := a.store.ImportItemMetrics(ctx, since); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_import_item_total Import items updated in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_import_item_total counter\n")
		writeMetricRows(w, "oaix_import_item_total", rows)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_import_item_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
	if count, err := a.store.ImportReactivatedTotal(ctx, since); err == nil {
		_, _ = fmt.Fprintf(w, "# HELP oaix_import_reactivated_total Import items that reactivated existing tokens in the last hour.\n")
		_, _ = fmt.Fprintf(w, "# TYPE oaix_import_reactivated_total counter\n")
		_, _ = fmt.Fprintf(w, "oaix_import_reactivated_total %d\n", count)
	} else {
		_, _ = fmt.Fprintf(w, "# oaix_import_reactivated_total unavailable: %s\n", prometheusLabel(err.Error()))
	}
}

func writeMetricRows(w io.Writer, name string, rows []store.MetricRow) {
	for _, row := range rows {
		labels := make([]string, 0, len(row.Labels))
		for key, value := range row.Labels {
			labels = append(labels, fmt.Sprintf("%s=\"%s\"", key, prometheusLabel(value)))
		}
		sort.Strings(labels)
		if len(labels) == 0 {
			_, _ = fmt.Fprintf(w, "%s %d\n", name, row.Value)
			continue
		}
		_, _ = fmt.Fprintf(w, "%s{%s} %d\n", name, strings.Join(labels, ","), row.Value)
	}
}

func prometheusLabel(value string) string {
	return strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(value)
}

func (a *App) tokenSelection(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	settings, err := a.store.GetTokenSelectionSettings(ctx, a.cfg.TokenPool.ActiveStreamCap)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	activeCap := a.tokens.SetActiveStreamCap(settings.ActiveStreamCap)
	writeJSON(w, http.StatusOK, map[string]any{
		"strategy":          "snapshot_round_robin",
		"active_stream_cap": activeCap,
		"settings":          settings,
		"snapshot":          a.tokens.Stats(),
	})
}

func (a *App) updateTokenSelection(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		ActiveStreamCap *int64 `json:"active_stream_cap"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if payload.ActiveStreamCap == nil {
		writeError(w, http.StatusBadRequest, errors.New("active_stream_cap is required"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	settings, err := a.store.UpdateTokenActiveStreamCapSettings(ctx, *payload.ActiveStreamCap, a.cfg.TokenPool.ActiveStreamCap)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	activeCap := a.tokens.SetActiveStreamCap(settings.ActiveStreamCap)
	_ = a.store.WriteAuditLog(ctx, "token_selection_concurrency_updated", "admin", "setting", store.TokenSelectionSettingKey, map[string]any{
		"active_stream_cap": activeCap,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"strategy":          "snapshot_round_robin",
		"active_stream_cap": activeCap,
		"settings":          settings,
		"snapshot":          a.tokens.Stats(),
	})
}

func (a *App) listTokens(w http.ResponseWriter, r *http.Request) {
	limit := queryInt(r, "limit", 100)
	offset := queryInt(r, "offset", 0)
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	tokenOpts := store.TokenListOptions{
		Limit:  limit,
		Offset: offset,
	}
	tokenOpts = tokenListOptionsFromRequest(r, tokenOpts)
	items, total, err := a.store.ListTokens(ctx, tokenOpts)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	asOf := store.TokenListStatusAsOf(tokenOpts)
	countsScope := store.AllResources()
	if tokenOpts.OwnerUserID > 0 {
		countsScope = store.OwnerResources(tokenOpts.OwnerUserID)
	}
	counts, planCounts, adminItems, pendingIDs, err := a.loadTokenListPresentation(r.Context(), countsScope, tokenOpts, asOf, items, queryBool(r, "include_quota", false))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"counts":          counts,
		"filtered_counts": counts,
		"plan_counts":     planCounts,
		"pagination": map[string]any{
			"limit":        limit,
			"offset":       offset,
			"returned":     len(items),
			"total":        total,
			"has_previous": offset > 0,
			"has_next":     offset+len(items) < total,
		},
		"items":                     adminItems,
		"quota_refresh_pending_ids": pendingIDs,
	})
}

func (a *App) loadTokenListMetadata(parent context.Context, scope store.ResourceScope, opts store.TokenListOptions, asOf time.Time) (store.TokenCounts, []store.TokenPlanCount, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	counts, plans, err := a.store.TokenListMetadataScoped(ctx, scope, opts, asOf)
	if err != nil && a.logger != nil {
		a.logger.Warn("token list metadata load failed", append(tokenListScopeAttrs(scope), "error", err)...)
	}
	return counts, plans, err
}

func (a *App) loadTokenListPresentation(parent context.Context, scope store.ResourceScope, opts store.TokenListOptions, asOf time.Time, tokens []store.Token, includeQuota bool) (store.TokenCounts, []store.TokenPlanCount, []adminTokenItem, []int64, error) {
	var wg sync.WaitGroup
	var counts store.TokenCounts
	var planCounts []store.TokenPlanCount
	var adminItems []adminTokenItem
	var pendingIDs []int64
	var metadataErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		counts, planCounts, metadataErr = a.loadTokenListMetadata(parent, scope, opts, asOf)
	}()
	go func() {
		defer wg.Done()
		adminItems, pendingIDs = a.adminTokenItemsAt(parent, tokens, includeQuota, asOf)
	}()
	wg.Wait()
	if metadataErr != nil {
		return store.TokenCounts{}, nil, nil, nil, metadataErr
	}
	return counts, planCounts, adminItems, pendingIDs, nil
}

func tokenListScopeAttrs(scope store.ResourceScope) []any {
	attrs := []any{"scope_all", scope.AllowAll}
	if scope.OwnerUserID != nil {
		attrs = append(attrs, "owner_user_id", *scope.OwnerUserID)
	}
	return attrs
}

func (a *App) listTokenCosts(w http.ResponseWriter, r *http.Request) {
	ids, err := parseAdminTokenIDs(r.URL.Query().Get("ids"), 100)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if len(ids) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"items": []store.TokenObservedCost{}})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	tokens, err := a.store.ListTokensByIDs(ctx, ids)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	costs, err := a.store.TokenObservedCostsCurrentSnapshot(ctx, tokens)
	if err != nil && !store.IsObservedCostsPartialError(err) {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	if err != nil && a.logger != nil {
		a.logger.Warn("admin token observed costs load failed", "error", err)
	}
	remoteUsage, remoteErr := a.store.Sub2APIUsageByTokens(ctx, tokens)
	if remoteErr != nil {
		writeError(w, http.StatusServiceUnavailable, remoteErr)
		return
	}
	items := make([]store.TokenObservedCost, 0, len(tokens))
	for _, token := range tokens {
		remote := remoteUsage[token.ID]
		remoteCost := remote.AccountCostUSD
		items = append(items, store.TokenObservedCost{
			ID:                      token.ID,
			ObservedCostUSD:         costs[token.ID],
			LocalObservedCostUSD:    costs[token.ID],
			Sub2APIObservedCostUSD:  &remoteCost,
			CombinedObservedCostUSD: combinedObservedCost(costs[token.ID], remoteCost),
			Sub2APIUsageSyncedAt:    remote.SyncedAt,
			Sub2APIUsageStale:       remote.Stale,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *App) importTokens(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	raw, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, 16*1024*1024))
	if readErr != nil {
		writeError(w, 400, readErr)
		return
	}
	var body any
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	payloads, queuePosition, err := parseImportPayload(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := a.preserveRecoveryImport(r, raw, payloads); err != nil {
		writeError(w, 400, err)
		return
	}
	payloads = dedupeImportPayloads(payloads)
	if len(payloads) == 0 {
		writeError(w, http.StatusBadRequest, errors.New("tokens must contain at least one usable import credential"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	job, result, err := a.completeTokenImport(ctx, payloads, queuePosition, "admin_api", "api")
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"job":    job,
		"result": result,
	})
}

func (a *App) completeTokenImport(ctx context.Context, payloads []map[string]any, queuePosition string, source string, auditActor string) (store.ImportJob, store.ImportResult, error) {
	ownerID, err := a.store.BootstrapUserID(ctx)
	if err != nil {
		return store.ImportJob{}, store.ImportResult{}, err
	}
	return a.completeTokenImportForOwner(ctx, ownerID, payloads, queuePosition, source, auditActor)
}

func (a *App) completeTokenImportForOwner(ctx context.Context, ownerUserID int64, payloads []map[string]any, queuePosition string, source string, auditActor string) (store.ImportJob, store.ImportResult, error) {
	originalPayloads := payloads
	upsertPayloads, preflightResult := a.prepareImportPayloads(ctx, originalPayloads)
	result, err := a.store.UpsertTokenPayloadsForOwner(ctx, ownerUserID, upsertPayloads, source)
	if err != nil {
		return store.ImportJob{}, store.ImportResult{}, err
	}
	result = mergeImportResults(preflightResult, result)
	job, err := a.store.CreateCompletedImportJobForOwner(ctx, ownerUserID, originalPayloads, queuePosition, result)
	if err != nil {
		return store.ImportJob{}, store.ImportResult{}, err
	}
	if a.tokens != nil {
		if err := a.tokens.Refresh(ctx); err != nil && a.logger != nil {
			a.logger.Warn("token snapshot refresh after import failed", "error", err)
		}
	}
	if a.store != nil {
		_ = a.store.WriteAuditLog(ctx, "token_import", auditActor, "import_job", strconv.FormatInt(job.ID, 10), map[string]any{
			"created": result.Created,
			"updated": result.Updated,
			"skipped": result.Skipped,
			"failed":  result.Failed,
			"source":  source,
		})
	}
	return job, result, nil
}

func (a *App) prepareImportPayloads(ctx context.Context, payloads []map[string]any) ([]map[string]any, store.ImportResult) {
	result := store.ImportResult{}
	out := make([]map[string]any, 0, len(payloads))
	client := oauth.NewHTTPClient(a.cfg.Upstream.OAuthTokenURL)
	client.ClientID = a.cfg.Upstream.OAuthClientID
	client.Scope = a.cfg.Upstream.OAuthScope
	for index, payload := range payloads {
		normalized, _ := importpayload.CleanCredentials(clonePayload(payload))
		refreshToken := importpayload.String(normalized, "refresh_token", "refreshToken")
		accessToken := importpayload.String(normalized, "access_token", "accessToken")
		if accessToken == "" {
			if token := importpayload.String(normalized, "token"); looksLikeAccessTokenText(token) {
				accessToken = token
			}
		}
		if refreshToken != "" && accessToken == "" {
			refreshed, err := refreshOAuthPayload(ctx, client, normalized, refreshToken)
			if err != nil {
				result.Failed++
				result.Items = append(result.Items, store.ImportResultItem{
					Index:        index,
					Action:       "failed",
					Status:       "failed",
					ErrorMessage: sanitizeImportError(err),
				})
				continue
			}
			normalized["_previous_refresh_token"] = refreshToken
			normalized["access_token"] = refreshed.AccessToken
			if refreshed.RefreshToken != "" {
				normalized["refresh_token"] = refreshed.RefreshToken
			}
			if refreshed.IDToken != "" {
				normalized["id_token"] = refreshed.IDToken
			}
			if refreshed.AccountID != "" {
				normalized["account_id"] = refreshed.AccountID
				normalized["chatgpt_account_id"] = refreshed.AccountID
			}
			if refreshed.Email != "" {
				normalized["email"] = refreshed.Email
			}
			if refreshed.PlanType != "" {
				normalized["plan_type"] = refreshed.PlanType
			}
			normalized["last_refresh"] = time.Now().UTC().Format(time.RFC3339Nano)
		}
		normalized["_import_index"] = index
		out = append(out, normalized)
	}
	return out, result
}

func refreshOAuthPayload(ctx context.Context, client *oauth.HTTPClient, payload map[string]any, refreshToken string) (oauth.RefreshResult, error) {
	clientID := stringFromImportPayload(payload, "client_id", "clientId", "oauth_client_id")
	if clientID != "" {
		return client.RefreshWithClientID(ctx, refreshToken, clientID)
	}
	return client.Refresh(ctx, refreshToken)
}

func mergeImportResults(left store.ImportResult, right store.ImportResult) store.ImportResult {
	if left.Failed == 0 && len(left.Items) == 0 {
		return right
	}
	right.Created += left.Created
	right.Updated += left.Updated
	right.Skipped += left.Skipped
	right.Failed += left.Failed
	if len(left.Tokens) > 0 {
		right.Tokens = append(left.Tokens, right.Tokens...)
	}
	if len(left.Items) > 0 {
		right.Items = append(left.Items, right.Items...)
	}
	return right
}

func clonePayload(payload map[string]any) map[string]any {
	out := make(map[string]any, len(payload))
	for key, value := range payload {
		out[key] = value
	}
	return out
}

func stringFromImportPayload(payload map[string]any, keys ...string) string {
	for _, key := range keys {
		if value, ok := payload[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func sanitizeImportError(err error) string {
	value := strings.TrimSpace(err.Error())
	if value == "" {
		return "token refresh failed"
	}
	if len(value) > 500 {
		value = value[:500]
	}
	return value
}

func (a *App) getToken(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("token_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid token id"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	token, err := a.store.GetToken(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("token not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	items, _ := a.adminTokenItems(r.Context(), []store.Token{*token}, queryBool(r, "include_quota", false))
	if len(items) > 0 {
		writeJSON(w, http.StatusOK, items[0])
		return
	}
	writeJSON(w, http.StatusOK, token)
}

func (a *App) getTokenRefreshToken(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r.Context())
	id, ok := pathInt64(w, r, "token_id")
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	token, err := a.store.GetToken(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("token not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	if token.IsOpenAIKey() {
		writeError(w, http.StatusBadRequest, errors.New("OpenAI API keys do not have refresh tokens"))
		return
	}
	if token.IsAgentIdentity() {
		writeError(w, http.StatusBadRequest, errors.New("refresh_token is not available for agent identity credentials"))
		return
	}
	refreshToken := strings.TrimSpace(token.RefreshToken)
	if refreshToken == "" {
		writeError(w, http.StatusNotFound, errors.New("refresh_token not found"))
		return
	}
	actor := "api"
	if auth != nil {
		actor = firstNonEmpty(auth.Role, actor)
	}
	_ = a.store.WriteAuditLog(ctx, "token_refresh_token_read", actor, "token", strconv.FormatInt(token.ID, 10), map[string]any{"owner_user_id": token.OwnerUserID})
	writeJSON(w, http.StatusOK, map[string]any{"refresh_token": refreshToken})
}

func (a *App) listImportBatches(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	items, err := a.store.ListImportJobSummaries(ctx, queryInt(r, "limit", 30), true)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *App) getImportJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid job id"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	job, err := a.store.GetImportJobSummary(ctx, id, true)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("import job not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	importItems, err := a.store.ListImportJobItems(ctx, id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	tokensByID, err := a.store.ListTokensByIDs(ctx, job.TokenIDs)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	adminItems, pendingIDs := a.adminTokenItems(r.Context(), orderTokensByID(tokensByID, job.TokenIDs), queryBool(r, "include_quota", false))
	writeJSON(w, http.StatusOK, map[string]any{
		"job":                       job,
		"items":                     sanitizeImportItems(importItems),
		"tokens":                    adminItems,
		"quota_refresh_pending_ids": pendingIDs,
	})
}

func (a *App) cancelImportJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid job id"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	job, err := a.store.CancelImportJob(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("import job not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job})
}

func (a *App) deleteImportJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("job_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid job id"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	if queryBool(r, "dry_run", false) {
		result, err := a.store.DeleteImportJobDryRun(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, http.StatusNotFound, errors.New("import job not found"))
			return
		}
		if err != nil {
			if strings.Contains(err.Error(), "cannot delete") {
				writeError(w, http.StatusConflict, err)
				return
			}
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run":        true,
			"job":            result.ImportJob,
			"token_ids":      result.TokenIDs,
			"deleted_tokens": result.DeletedTokens,
		})
		return
	}
	result, err := a.store.DeleteImportJobWithTokens(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("import job not found"))
		return
	}
	if err != nil {
		if strings.Contains(err.Error(), "cannot delete") {
			writeError(w, http.StatusConflict, err)
			return
		}
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	_ = a.tokens.Refresh(ctx)
	_ = a.store.WriteAuditLog(ctx, "token_import_job_delete", "api", "import_job", strconv.FormatInt(id, 10), map[string]any{
		"job_id":         id,
		"token_ids":      result.TokenIDs,
		"deleted_tokens": result.DeletedTokens,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"job":            result.ImportJob,
		"token_ids":      result.TokenIDs,
		"deleted_tokens": result.DeletedTokens,
	})
}

func orderTokensByID(tokens []store.Token, ids []int64) []store.Token {
	if len(tokens) == 0 || len(ids) == 0 {
		return tokens
	}
	byID := make(map[int64]store.Token, len(tokens))
	for _, token := range tokens {
		byID[token.ID] = token
	}
	ordered := make([]store.Token, 0, len(tokens))
	seen := make(map[int64]struct{}, len(tokens))
	for _, id := range ids {
		token, ok := byID[id]
		if !ok {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ordered = append(ordered, token)
	}
	return ordered
}

func sanitizeImportItems(items []store.ImportItem) []adminImportItem {
	out := make([]adminImportItem, 0, len(items))
	for _, item := range items {
		out = append(out, adminImportItem{
			ID:                         item.ID,
			JobID:                      item.JobID,
			ItemIndex:                  item.ItemIndex,
			Status:                     item.Status,
			TokenID:                    item.TokenID,
			Action:                     item.Action,
			ErrorMessage:               item.ErrorMessage,
			ValidationMS:               item.ValidationMS,
			PublishMS:                  item.PublishMS,
			ValidationStarted:          item.ValidationStarted,
			ValidationFinished:         item.ValidationFinished,
			PublishedAt:                item.PublishedAt,
			MatchedExistingTokenID:     item.MatchedExistingTokenID,
			PublishAttempted:           item.PublishAttempted,
			PublishSkippedReason:       item.PublishSkippedReason,
			Reactivated:                item.Reactivated,
			PreviousIsActive:           item.PreviousIsActive,
			NextIsActive:               item.NextIsActive,
			PreviousDisabledAt:         item.PreviousDisabledAt,
			NextDisabledAt:             item.NextDisabledAt,
			RefreshErrorCode:           item.RefreshErrorCode,
			RefreshErrorMessageExcerpt: item.RefreshErrorMessageExcerpt,
			CreatedAt:                  item.CreatedAt,
			UpdatedAt:                  item.UpdatedAt,
		})
	}
	return out
}

func (a *App) batchTokens(w http.ResponseWriter, r *http.Request) {
	var payload tokenBatchPayload
	if err := decodeJSON(r, &payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	action := strings.TrimSpace(strings.ToLower(payload.Action))
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	if handled := a.batchTokenSetMutation(w, r, ctx, store.AllResources(), payload, action, "api"); handled {
		return
	}
	if len(payload.TokenIDs) == 0 || len(payload.TokenIDs) > 500 || payload.AllFiltered {
		writeError(w, http.StatusBadRequest, errors.New("token_ids must contain 1..500 ids"))
		return
	}
	var updated, deleted, failed int
	var results []any
	var availabilityTokens []store.Token
	for _, id := range payload.TokenIDs {
		if id <= 0 {
			failed++
			continue
		}
		switch action {
		case "activate", "deactivate", "set_active":
			active := action == "activate"
			if payload.Active != nil {
				active = *payload.Active
			}
			token, err := a.store.SetTokenActive(ctx, id, active, payload.ClearCooldown)
			if err != nil {
				failed++
			} else {
				updated++
				availabilityTokens = append(availabilityTokens, *token)
			}
		case "delete":
			if err := a.store.DeleteToken(ctx, id); err != nil {
				failed++
			} else {
				deleted++
			}
		case "clear_cooldown":
			token, err := a.store.ClearTokenCooldown(ctx, id)
			if err != nil {
				failed++
			} else {
				updated++
				availabilityTokens = append(availabilityTokens, *token)
			}
		case "set_plan":
			plan := payload.PlanType
			if _, err := a.store.UpdateTokenMetadata(ctx, store.TokenMetadataUpdate{TokenID: id, PlanType: &plan}); err != nil {
				failed++
			} else {
				updated++
			}
		case "set_remark":
			remark := payload.Remark
			if _, err := a.store.UpdateTokenMetadata(ctx, store.TokenMetadataUpdate{TokenID: id, Remark: &remark}); err != nil {
				failed++
			} else {
				updated++
			}
		case "probe":
			token, err := a.store.GetToken(ctx, id)
			if err != nil {
				failed++
				continue
			}
			results = append(results, a.probeTokenWithAccess(ctx, *token, payload.Model))
			updated++
		case "quota_refresh":
			token, err := a.store.GetToken(ctx, id)
			if err != nil {
				failed++
				continue
			}
			if a.quota != nil {
				a.quota.clear([]int64{id})
			}
			items, _ := a.adminTokenItems(ctx, []store.Token{*token}, true)
			if len(items) > 0 {
				results = append(results, items[0])
				updated++
			} else {
				failed++
			}
		case "export":
			token, err := a.store.GetToken(ctx, id)
			if err != nil {
				failed++
				continue
			}
			results = append(results, token)
		default:
			writeError(w, http.StatusBadRequest, errors.New("action must be activate, deactivate, set_active, delete, probe, quota_refresh, clear_cooldown, set_plan, set_remark, or export"))
			return
		}
	}
	_ = a.tokens.Refresh(ctx)
	_ = a.store.WriteAuditLog(ctx, "token_batch_"+action, "api", "token", "", payload)
	for index := range availabilityTokens {
		a.syncSub2APIAvailabilityAsync(&availabilityTokens[index], "admin_batch_"+action)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"updated": updated,
		"deleted": deleted,
		"failed":  failed,
		"results": results,
	})
}

func (a *App) batchTokenSetMutation(w http.ResponseWriter, r *http.Request, ctx context.Context, scope store.ResourceScope, payload tokenBatchPayload, action string, auditActor string) bool {
	active := false
	clearCooldown := payload.ClearCooldown
	switch action {
	case "activate", "enable":
		active = true
		clearCooldown = true
	case "deactivate", "disable":
		active = false
		clearCooldown = true
	case "set_active":
		if payload.Active == nil {
			writeError(w, http.StatusBadRequest, errors.New("active is required for set_active"))
			return true
		}
		active = *payload.Active
	case "delete":
		// handled below
	default:
		return false
	}
	if payload.AllFiltered {
		if len(payload.TokenIDs) > 0 {
			writeError(w, http.StatusBadRequest, errors.New("token_ids and all_filtered cannot be combined"))
			return true
		}
	} else if len(payload.TokenIDs) == 0 || len(payload.TokenIDs) > 500 {
		writeError(w, http.StatusBadRequest, errors.New("token_ids must contain 1..500 ids"))
		return true
	}

	var affected int64
	var err error
	filters := tokenListOptionsFromRequest(r, store.TokenListOptions{})
	if action == "delete" {
		if payload.AllFiltered {
			affected, err = a.store.DeleteTokensFilteredScoped(ctx, scope, filters, payload.ExcludedTokenIDs)
		} else {
			affected, err = a.store.DeleteTokensByIDsScoped(ctx, scope, payload.TokenIDs)
		}
	} else if payload.AllFiltered {
		affected, err = a.store.SetTokensActiveFilteredScoped(ctx, scope, filters, payload.ExcludedTokenIDs, active, clearCooldown)
	} else {
		affected, err = a.store.SetTokensActiveByIDsScoped(ctx, scope, payload.TokenIDs, active, clearCooldown)
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return true
	}
	if a.tokens != nil {
		_ = a.tokens.Refresh(ctx)
	}
	auditDetails := map[string]any{
		"action":             action,
		"affected":           affected,
		"all_filtered":       payload.AllFiltered,
		"token_ids_count":    len(payload.TokenIDs),
		"excluded_ids_count": len(payload.ExcludedTokenIDs),
		"filters": map[string]any{
			"q": filters.Query, "status": filters.Status, "plan": filters.Plan,
			"owner_user_id": filters.OwnerUserID, "source": filters.Source, "source_file": filters.SourceFile,
		},
	}
	_ = a.store.WriteAuditLog(ctx, "token_batch_"+action, auditActor, "token", "filtered", auditDetails)
	updated := int64(0)
	deleted := int64(0)
	if action == "delete" {
		deleted = affected
	} else {
		updated = affected
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"updated": updated,
		"deleted": deleted,
		"failed":  0,
	})
	return true
}

func (a *App) updateTokenActivation(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("token_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid token id"))
		return
	}
	var payload struct {
		Active        bool `json:"active"`
		ClearCooldown bool `json:"clear_cooldown"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	token, err := a.store.SetTokenActive(ctx, id, payload.Active, payload.ClearCooldown)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("token not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	_ = a.tokens.Refresh(ctx)
	_ = a.store.WriteAuditLog(ctx, "token_activation", "api", "token", strconv.FormatInt(id, 10), payload)
	a.syncSub2APIAvailabilityAsync(token, "admin_activation")
	writeJSON(w, http.StatusOK, token)
}

func (a *App) updateTokenRemark(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("token_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid token id"))
		return
	}
	var payload struct {
		Remark string `json:"remark"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	token, err := a.store.UpdateTokenRemark(ctx, id, payload.Remark)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("token not found"))
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	_ = a.store.WriteAuditLog(ctx, "token_remark", "api", "token", strconv.FormatInt(id, 10), payload)
	writeJSON(w, http.StatusOK, token)
}

func (a *App) deleteToken(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("token_id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid token id"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := a.store.DeleteToken(ctx, id); errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, errors.New("token not found"))
		return
	} else if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	_ = a.tokens.Refresh(ctx)
	_ = a.store.WriteAuditLog(ctx, "token_delete", "api", "token", strconv.FormatInt(id, 10), nil)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "deleted": true})
}

func (a *App) listRequests(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	summary, err := a.store.RequestLogSummary(ctx, 24)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	opts := requestLogOptionsFromRequest(r)
	items, total, err := a.store.ListRequestLogsFiltered(ctx, opts)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"summary": summary, "items": items, "pagination": pagination(opts.Limit, opts.Offset, len(items), total)})
}

func (a *App) analytics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	payload, err := a.store.RequestAnalytics(ctx, queryInt(r, "hours", 24))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (a *App) runtime(w http.ResponseWriter, r *http.Request) {
	scheduler := map[string]any{
		"claims":            a.tokens.ClaimCounters(),
		"snapshots":         a.tokens.SnapshotDiagnostics(20),
		"top_active_tokens": a.tokens.ActiveTokenDiagnostics(50),
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if settings, err := a.store.GetTokenSelectionSettings(ctx, a.cfg.TokenPool.ActiveStreamCap); err == nil {
		scheduler["token_selection_settings"] = settings
	} else {
		scheduler["token_selection_settings_error"] = err.Error()
	}
	if a.proxy != nil {
		scheduler["ordinary_429_cooldown_seconds"] = int64(a.proxy.Ordinary429Cooldown() / time.Second)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"token_pool":  a.tokens.Stats(),
		"scheduler":   scheduler,
		"request_log": a.logs.Stats(),
		"upstream":    a.proxy.TransportStats(),
		"state_commit": map[string]any{
			"failures": a.proxy.StateCommitFailures(),
		},
		"db_pool": a.store.PoolStats(),
		"config":  a.cfg.SanitizedSummary(),
	})
}

func (a *App) listSettings(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	items, err := a.store.ListSettings(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *App) updateSetting(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.PathValue("key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, errors.New("setting key is required"))
		return
	}
	if key == codexticket.SettingKey || key == store.TokenModelAccessSettingKey || key == store.Ordinary429CooldownSettingKey || key == store.GPT6AstraLongContextSettingKey || key == egress.PolicyKey || key == admindiag.PolicyKey {
		writeError(w, http.StatusBadRequest, errors.New("this setting must be updated through its dedicated API"))
		return
	}
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, 1024*1024))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if !json.Valid(body) {
		writeError(w, http.StatusBadRequest, errors.New("setting value must be valid JSON"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	item, err := a.store.UpsertSetting(ctx, key, body)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	_ = a.store.WriteAuditLog(ctx, "setting_update", "api", "setting", key, json.RawMessage(body))
	writeJSON(w, http.StatusOK, item)
}

func (a *App) responses(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/responses", Stream: requestStream(r)})
}

// experimentalResponses is an admin-only, request-scoped experiment lane.
// It never changes the normal /v1/responses defaults or token settings.
// Query parameters are deliberately allowlisted so experiments cannot inject
// arbitrary upstream headers or alter global scheduler configuration.
func (a *App) experimentalResponses(w http.ResponseWriter, r *http.Request) {
	if tokenID := queryInt64(r, "token_id", 0); tokenID > 0 {
		w.Header().Set("X-OAIX-Experiment", "true")
		r = r.Clone(r.Context())
		r.Header = r.Header.Clone()
		r.Header.Set("X-OAIX-Experiment", "true")
		endpoint := "/v1/responses"
		if raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("endpoint"))); raw != "" {
			if raw != "chat" && raw != "responses" {
				writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "endpoint must be responses or chat"})
				return
			}
			if raw == "chat" {
				endpoint = "/v1/chat/completions"
			}
		}
		intent := proxy.RequestIntent{
			Endpoint:      endpoint,
			Stream:        requestStream(r),
			TargetTokenID: tokenID,
			Experiment:    true,
			MaxAttempts:   1,
		}
		if raw := strings.TrimSpace(r.URL.Query().Get("fingerprint_enabled")); raw != "" {
			enabled, ok := parseExperimentBool(raw)
			if !ok {
				writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "fingerprint_enabled must be true or false"})
				return
			}
			intent.CodexFingerprintEnabled = &enabled
		}
		if raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("fingerprint_mode"))); raw != "" {
			switch raw {
			case "off", "device", "session", "full":
				if intent.CodexFingerprintEnabled != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "fingerprint_mode cannot be combined with fingerprint_enabled"})
					return
				}
				intent.CodexFingerprintMode = raw
			default:
				writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "fingerprint_mode must be off, device, session, or full"})
				return
			}
		}
		intent.UpstreamUserAgent = boundedExperimentValue(r.URL.Query().Get("user_agent"), 512)
		intent.UpstreamOriginator = boundedExperimentValue(r.URL.Query().Get("originator"), 128)
		for key, dst := range map[string]*bool{
			"connection_close":    &intent.CloseUpstreamConnection,
			"disable_compression": &intent.DisableUpstreamCompression,
			"http1_only":          &intent.ForceUpstreamHTTP1,
		} {
			if raw := strings.TrimSpace(r.URL.Query().Get(key)); raw != "" {
				value, ok := parseExperimentBool(raw)
				if !ok {
					writeJSON(w, http.StatusBadRequest, map[string]any{"detail": key + " must be true or false"})
					return
				}
				*dst = value
			}
		}
		if sessionID := boundedExperimentValue(r.URL.Query().Get("session_id"), 256); sessionID != "" {
			// Prompt-cache experiments use the legacy underscore spelling that
			// the routing layer recognizes; this remains request-scoped.
			r.Header.Set("Session_id", sessionID)
		}
		a.proxyRequest(w, r, intent)
		return
	}
	writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "token_id is required and must be positive"})
}

func (a *App) alphaSearch(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{
		Endpoint:            "/v1/alpha/search",
		Method:              http.MethodPost,
		UpstreamContentType: "application/json",
		UpstreamAccept:      "application/json",
	})
}

func (a *App) getResponse(w http.ResponseWriter, r *http.Request) {
	responseID := strings.TrimSpace(r.PathValue("response_id"))
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/responses/{id}", Method: http.MethodGet, UpstreamSuffix: responseID})
}

func (a *App) deleteResponse(w http.ResponseWriter, r *http.Request) {
	responseID := strings.TrimSpace(r.PathValue("response_id"))
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/responses/{id}", Method: http.MethodDelete, UpstreamSuffix: responseID})
}

func (a *App) cancelResponse(w http.ResponseWriter, r *http.Request) {
	responseID := strings.TrimSpace(r.PathValue("response_id"))
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/responses/{id}/cancel", Method: http.MethodPost, UpstreamSuffix: responseID + "/cancel"})
}

func (a *App) responsesCompact(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/responses/compact", Stream: requestStream(r), Compact: true})
}

func (a *App) chatCompletions(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/chat/completions", Stream: requestStream(r)})
}

func (a *App) imagesGenerations(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/images/generations", Stream: requestStream(r), Model: "gpt-image-2"})
}

func (a *App) imagesEdits(w http.ResponseWriter, r *http.Request) {
	a.proxyRequest(w, r, proxy.RequestIntent{Endpoint: "/v1/images/edits", Stream: requestStream(r), Model: "gpt-image-2"})
}

func (a *App) proxyRequest(w http.ResponseWriter, r *http.Request, intent proxy.RequestIntent) {
	auth := authFromContext(r.Context())
	if auth == nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"detail": "Invalid or missing API key"})
		return
	}
	ownerID, err := auth.proxyOwner(r.Context(), a.store)
	if err != nil {
		writeJSON(w, http.StatusForbidden, map[string]any{"detail": err.Error()})
		return
	}
	intent.OwnerUserID = ownerID
	intent.APIKeyID = auth.APIKeyID
	if value := strings.TrimSpace(r.Header.Get("X-OAIX-Target-Token-ID")); value != "" {
		parsed, parseErr := strconv.ParseInt(value, 10, 64)
		if parseErr != nil || parsed <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "invalid X-OAIX-Target-Token-ID"})
			return
		}
		intent.TargetTokenID = parsed
	}
	selectionMode := strings.ToLower(strings.TrimSpace(r.Header.Get("X-OAIX-Selection-Mode")))
	if selectionMode == "marketplace" || selectionMode == "marketplace-priced" {
		if intent.TargetTokenID > 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "X-OAIX-Target-Token-ID cannot be used with marketplace selection"})
			return
		}
		if !auth.IsService && !auth.IsAdmin {
			writeJSON(w, http.StatusForbidden, map[string]any{"detail": "marketplace selection requires service or admin auth"})
			return
		}
		var excludeOwnerID int64
		if value := strings.TrimSpace(r.Header.Get("X-OAIX-Exclude-Owner")); value != "" {
			parsed, parseErr := strconv.ParseInt(value, 10, 64)
			if parseErr != nil || parsed <= 0 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"detail": "invalid X-OAIX-Exclude-Owner"})
				return
			}
			excludeOwnerID = parsed
		}
		intent.SelectionMode = selectionMode
		intent.CallerOwnerUserID = ownerID
		intent.ExcludeOwnerUserID = excludeOwnerID
	}
	a.proxy.Proxy(w, r, intent)
}

func (a *App) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				if a.logger != nil {
					a.logger.Error("panic recovered", "panic", recovered, "path", r.URL.Path)
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal server error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (a *App) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PATCH,DELETE,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization,Content-Type,Content-Encoding,X-API-Key,X-Request-ID,Idempotency-Key,X-OAIX-Act-As-User,X-OAIX-Selection-Mode,X-OAIX-Exclude-Owner,X-OAIX-Target-Token-ID,X-OAIX-Routing-Attempt-ID")
		w.Header().Set("Access-Control-Expose-Headers", "X-Request-ID,X-OAIX-Idempotency-Status")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func parseImportPayload(body any) ([]map[string]any, string, error) {
	queuePosition := "front"
	var values []any
	switch typed := body.(type) {
	case map[string]any:
		if qp, ok := typed["import_queue_position"].(string); ok && strings.TrimSpace(qp) != "" {
			queuePosition = strings.TrimSpace(qp)
		}
		if payloads, ok := sub2APIImportPayloads(typed); ok {
			return payloads, queuePosition, nil
		}
		if list, ok := typed["tokens"].([]any); ok {
			values = list
		} else {
			values = []any{typed}
		}
	case string:
		values = []any{typed}
	case []any:
		values = typed
	default:
		return nil, queuePosition, errors.New("body must be a token object, an array, or {tokens: [...]}")
	}
	payloads := make([]map[string]any, 0, len(values))
	for _, value := range values {
		switch item := value.(type) {
		case string:
			text := strings.TrimSpace(item)
			if text != "" {
				if payload := importPayloadFromString(text); payload != nil {
					payloads = append(payloads, payload)
				}
			}
		case map[string]any:
			if normalized := normalizeImportPayloadMap(item); normalized != nil {
				payloads = append(payloads, normalized)
			}
		default:
			return nil, queuePosition, fmt.Errorf("unsupported token payload %T", value)
		}
	}
	return payloads, queuePosition, nil
}

func sub2APIImportPayloads(record map[string]any) ([]map[string]any, bool) {
	accounts, ok := record["accounts"].([]any)
	if !ok {
		return nil, false
	}

	// A valid refresh token is the preferred identity for a normal sub2api
	// export. If one refresh token is repeated for multiple distinct account
	// identities in the same export, treating it as the identity would collapse
	// otherwise distinct accounts and the worker would try to refresh the shared
	// placeholder. Preserve each access-token account only in that narrow,
	// internally inconsistent case; access-only normalization will add an
	// oaix-owned sentinel refresh token later.
	refreshIdentityVariants := make(map[string]map[string]struct{})
	for _, item := range accounts {
		account, ok := item.(map[string]any)
		if !ok {
			continue
		}
		credentials, ok := account["credentials"].(map[string]any)
		if !ok {
			continue
		}
		refreshToken := importpayload.NormalizeCredential(credentials["refresh_token"])
		if refreshToken == "" {
			continue
		}
		identity := sub2APIAccountIdentity(account, credentials)
		if identity == "" {
			continue
		}
		variants := refreshIdentityVariants[refreshToken]
		if variants == nil {
			variants = make(map[string]struct{})
			refreshIdentityVariants[refreshToken] = variants
		}
		variants[identity] = struct{}{}
	}

	payloads := make([]map[string]any, 0, len(accounts))
	for _, item := range accounts {
		account, ok := item.(map[string]any)
		if !ok {
			continue
		}
		payload, ok := sub2APIAccountImportPayload(account)
		if ok {
			credentials, _ := account["credentials"].(map[string]any)
			refreshToken := importpayload.NormalizeCredential(credentials["refresh_token"])
			accessToken := importpayload.NormalizeCredential(credentials["access_token"])
			if payload["auth_mode"] != importpayload.OpenAIKeyMode && refreshToken != "" && accessToken != "" && len(refreshIdentityVariants[refreshToken]) > 1 {
				delete(payload, "refresh_token")
				payload["access_token"] = accessToken
			}
			preserveImportPayloadControlFields(payload, record)
			payloads = append(payloads, payload)
		}
	}
	return payloads, true
}

func sub2APIAccountIdentity(account, credentials map[string]any) string {
	for _, key := range []string{"chatgpt_account_id", "account_id", "email"} {
		if value := strings.TrimSpace(stringFromAny(credentials[key])); value != "" {
			return key + ":" + strings.ToLower(value)
		}
	}
	if value := strings.TrimSpace(stringFromAny(account["name"])); value != "" {
		return "name:" + strings.ToLower(value)
	}
	return ""
}

func sub2APIAccountImportPayload(account map[string]any) (map[string]any, bool) {
	credentials, ok := account["credentials"].(map[string]any)
	if !ok {
		return nil, false
	}
	if payload, handled := importpayload.OpenAIKeyPayload(credentials); handled {
		return payload, payload != nil && importpayload.OpenAIProvider(account)
	}
	if payload, agent := agentidentity.NormalizePayload(map[string]any{"credentials": credentials}); agent {
		copyStringField(payload, account, "platform", "platform")
		copyStringField(payload, account, "type", "account_type")
		copyStringField(payload, account, "name", "name")
		if payload["email"] == nil {
			copyStringField(payload, account, "name", "email")
		}
		if disabled, ok := boolFromAny(credentials["disabled"]); ok && disabled {
			payload["is_active"] = false
		}
		return payload, true
	}
	refreshToken := importpayload.NormalizeCredential(credentials["refresh_token"])
	accessToken := importpayload.NormalizeCredential(credentials["access_token"])
	redactedCredentialCount := 0
	for _, key := range []string{"refresh_token", "access_token"} {
		if value, ok := credentials[key].(string); ok && importpayload.IsRedactedCredential(value) {
			redactedCredentialCount++
		}
	}
	if refreshToken == "" && accessToken == "" {
		if redactedCredentialCount == 0 {
			return nil, false
		}
		payload := map[string]any{importRedactedCredentialCountKey: redactedCredentialCount}
		copyStringField(payload, credentials, "account_id", "account_id")
		copyStringField(payload, credentials, "email", "email")
		if payload["email"] == nil {
			copyStringField(payload, account, "name", "email")
		}
		return payload, true
	}
	payload := map[string]any{}
	if redactedCredentialCount > 0 {
		payload[importRedactedCredentialCountKey] = redactedCredentialCount
	}
	if refreshToken != "" {
		payload["refresh_token"] = refreshToken
	} else {
		payload["access_token"] = accessToken
	}
	copyStringField(payload, credentials, "account_id", "account_id")
	copyStringField(payload, credentials, "chatgpt_account_id", "chatgpt_account_id")
	copyStringField(payload, credentials, "chatgpt_user_id", "chatgpt_user_id")
	copyStringField(payload, credentials, "organization_id", "organization_id")
	copyStringField(payload, credentials, "email", "email")
	copyStringField(payload, credentials, "id_token", "id_token")
	copyStringField(payload, credentials, "client_id", "client_id")
	copyStringField(payload, credentials, "plan_type", "plan_type")
	copyStringField(payload, credentials, "type", "type")
	copyStringField(payload, account, "platform", "platform")
	copyStringField(payload, account, "type", "account_type")
	if payload["email"] == nil {
		copyStringField(payload, account, "name", "email")
	}
	if disabled, ok := boolFromAny(credentials["disabled"]); ok && disabled {
		payload["is_active"] = false
	}
	return payload, true
}

func copyStringField(dst map[string]any, src map[string]any, srcKey string, dstKey string) {
	if value := strings.TrimSpace(stringFromAny(src[srcKey])); value != "" {
		dst[dstKey] = value
	}
}

func boolFromAny(value any) (bool, bool) {
	if flag, ok := value.(bool); ok {
		return flag, true
	}
	return false, false
}

func importPayloadFromString(value string) map[string]any {
	value = strings.TrimSpace(value)
	if strings.HasPrefix(value, "sk-") {
		payload, _ := importpayload.OpenAIKeyPayload(map[string]any{"token": value})
		return payload
	}
	if strings.Contains(value, "sk-") && strings.ContainsAny(value, " \t\"={}") {
		return nil
	}
	if importpayload.IsRedactedCredential(value) {
		return map[string]any{importRedactedCredentialCountKey: 1}
	}
	if looksLikeAccessTokenText(value) {
		return map[string]any{"access_token": value}
	}
	return map[string]any{"refresh_token": value}
}

func normalizeImportPayloadMap(payload map[string]any) map[string]any {
	if normalized, handled := importpayload.OpenAIKeyPayload(payload); handled {
		return normalized
	}
	if normalized, ok := sub2APIAccountImportPayload(payload); ok {
		preserveImportPayloadControlFields(normalized, payload)
		return normalized
	}
	out, redactedCredentialCount := importpayload.CleanCredentials(payload)
	if redactedCredentialCount > 0 {
		out[importRedactedCredentialCountKey] = redactedCredentialCount
	}
	if _, hasAccess := out["access_token"]; !hasAccess {
		if value := importpayload.String(out, "accessToken"); value != "" {
			out["access_token"] = value
		}
	}
	if _, hasRefresh := out["refresh_token"]; !hasRefresh {
		if value := importpayload.String(out, "refreshToken"); value != "" {
			out["refresh_token"] = value
		}
	}
	if _, hasAccess := out["access_token"]; !hasAccess {
		if _, hasRefresh := out["refresh_token"]; !hasRefresh {
			if value := importpayload.String(out, "token"); value != "" {
				text := value
				if looksLikeAccessTokenText(text) {
					out["access_token"] = text
				} else {
					out["refresh_token"] = text
				}
			}
		}
	}
	return out
}

func preserveImportPayloadControlFields(dst map[string]any, src map[string]any) {
	if dst == nil || src == nil {
		return
	}
	for _, key := range []string{
		"_share_enabled", "_share_status", "share_enabled", "shareEnabled", "share_status", "shareStatus",
		"recovery_document_id", "name", "source_file", "_import_index", "_previous_refresh_token", importRedactedCredentialCountKey,
	} {
		if value, ok := src[key]; ok {
			dst[key] = value
		}
	}
}

func looksLikeAccessTokenText(value string) bool {
	value = strings.TrimSpace(value)
	return strings.HasPrefix(value, "eyJ")
}

func requestStream(r *http.Request) bool {
	if strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/event-stream") {
		return true
	}
	return strings.Contains(strings.ToLower(r.URL.RawQuery), "stream=true")
}

func queryInt(r *http.Request, key string, fallback int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func parseExperimentBool(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func boundedExperimentValue(raw string, max int) string {
	value := strings.TrimSpace(raw)
	if len(value) > max {
		return value[:max]
	}
	return value
}

func queryBool(r *http.Request, key string, fallback bool) bool {
	raw := strings.TrimSpace(strings.ToLower(r.URL.Query().Get(key)))
	if raw == "" {
		return fallback
	}
	switch raw {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func bearerToken(r *http.Request) string {
	value := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(value), "bearer ") {
		return strings.TrimSpace(value[7:])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	message := "request failed"
	if err != nil && strings.TrimSpace(err.Error()) != "" {
		message = err.Error()
	}
	writeJSON(w, status, map[string]any{
		"detail": message,
		"error": map[string]any{
			"code":      httpStatusErrorCode(status),
			"message":   message,
			"retryable": status == http.StatusTooManyRequests || status >= 500,
		},
		"request_id": w.Header().Get("X-Request-ID"),
	})
}

func httpStatusErrorCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusServiceUnavailable:
		return "service_unavailable"
	case http.StatusBadGateway:
		return "bad_gateway"
	default:
		if status >= 500 {
			return "internal_error"
		}
		return "request_error"
	}
}
