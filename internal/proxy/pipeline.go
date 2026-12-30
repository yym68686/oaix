package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/yym68686/oaix/internal/egress"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yym68686/oaix/internal/affinity"
	"github.com/yym68686/oaix/internal/agentidentity"
	"github.com/yym68686/oaix/internal/agentidentitytask"
	"github.com/yym68686/oaix/internal/codexticket"
	"github.com/yym68686/oaix/internal/config"
	"github.com/yym68686/oaix/internal/cooldown"
	"github.com/yym68686/oaix/internal/logs"
	"github.com/yym68686/oaix/internal/oauth"
	"github.com/yym68686/oaix/internal/observability"
	"github.com/yym68686/oaix/internal/protocol/openai"
	"github.com/yym68686/oaix/internal/protocol/sse"
	"github.com/yym68686/oaix/internal/recovery"
	"github.com/yym68686/oaix/internal/store"
	"github.com/yym68686/oaix/internal/tokens"
	"github.com/yym68686/oaix/internal/transport"
	"github.com/yym68686/oaix/internal/upstreamerror"
)

const (
	maxRejectedEncryptedContentRetries = 64
	authFailureRefreshTimeout          = 15 * time.Second
	authFailureCooldown                = 5 * time.Second
	tokenModelCapabilityLossTTL        = time.Hour
	tokenModelCapabilityRefreshTimeout = 30 * time.Second
)

type upstreamTransport interface {
	agentidentity.RequestDoer
	DoWithOptions(context.Context, *http.Request, transport.RequestOptions) (*http.Response, error)
	Stats() transport.Stats
	CloseIdleConnections()
}

type Pipeline struct {
	codexTickets                *codexticket.Service
	ticketTransport             *transport.Client
	cfg                         config.Config
	logger                      *slog.Logger
	tokens                      *tokens.Manager
	transport                   upstreamTransport
	logs                        *logs.Writer
	store                       tokenStateStore
	affinity                    affinity.Store
	oauthClient                 oauth.Client
	modelCapabilityLossHandler  TokenModelCapabilityLossHandler
	agentIdentityTaskMu         sync.Mutex
	agentIdentityTasks          *agentidentitytask.Coordinator
	agentIdentityCredentials    sync.Map
	activeRequestsMu            sync.RWMutex
	activeRequestsByOwner       map[int64]int64
	commitFailures              atomic.Int64
	ordinary429CooldownNanos    atomic.Int64
	gpt6AstraLongContextPricing atomic.Bool
	egressRecorder              atomic.Pointer[egress.Recorder]
}

type TokenModelCapabilityLoss struct {
	TokenID     int64
	OwnerUserID int64
	Model       string
	Detail      string
	RequestID   string
	ValidUntil  time.Time
}

type TokenModelCapabilityLossHandler func(ctx context.Context, loss TokenModelCapabilityLoss) error

type tokenStateStore interface {
	MarkTokenSuccess(ctx context.Context, tokenID int64) error
	MarkTokenError(ctx context.Context, tokenID int64, message string, deactivate bool, cooldownUntil *time.Time) error
	MarkTokenErrorWithContext(ctx context.Context, tokenID int64, message string, deactivate bool, cooldownUntil *time.Time, eventCtx store.TokenStateEventContext) error
	InsertGatewayRequestAttempt(ctx context.Context, item store.GatewayRequestAttempt) (int64, error)
}

type tokenSecretUpdater interface {
	UpdateTokenSecret(ctx context.Context, update store.TokenSecretUpdate) error
}

type tokenOAuthClientIDStore interface {
	TokenOAuthClientID(ctx context.Context, tokenID int64) (string, error)
}

type agentIdentityCredentialCacheEntry struct {
	Credentials    agentidentity.Credentials
	TokenUpdatedAt time.Time
}

type RequestIntent struct {
	SettlementNonce     string
	Endpoint            string
	Model               string
	OwnerUserID         int64
	APIKeyID            *int64
	SelectionMode       string
	CallerOwnerUserID   int64
	ExcludeOwnerUserID  int64
	TargetTokenID       int64
	ServiceTier         string
	RequireFast         bool
	Stream              bool
	Compact             bool
	Method              string
	UpstreamSuffix      string
	UpstreamEndpoint    string
	UpstreamContentType string
	UpstreamAccept      string
	ResponseModelAlias  string
	ImageResponseFormat string
	ImageStreamPrefix   string
	ToolSearchKeyFixes  int
	// CodexFingerprintEnabled is an experiment-only, request-scoped override.
	// nil preserves the account's persisted default.
	CodexFingerprintEnabled    *bool
	CodexFingerprintMode       string
	Experiment                 bool
	UpstreamUserAgent          string
	UpstreamOriginator         string
	CloseUpstreamConnection    bool
	DisableUpstreamCompression bool
	ForceUpstreamHTTP1         bool
	// MaxAttempts bounds retries for an experiment request only.
	MaxAttempts int
}

type Attempt struct {
	Index                  int
	RequestID              string
	Intent                 RequestIntent
	Claim                  *tokens.Claim
	Body                   []byte
	Document               *RequestDocument
	StartedAt              time.Time
	RetryCause             Outcome
	UpstreamURL            string
	Method                 string
	PromptCache            *PromptCacheContext
	CodexFingerprint       *CodexFingerprintContext
	StreamState            StreamAttemptState
	DownstreamConnectionID string
}

type AttemptResult struct {
	Status              int
	Retry               bool
	Committed           bool
	StreamState         StreamAttemptState
	Usage               *UsageMetrics
	ResponseID          string
	FirstTokenAt        *time.Time
	ErrorBody           []byte
	ErrorHeaders        http.Header
	ResponsesFailure    *responsesFailureTerminal
	StreamDeliveryTrace *store.StreamDeliveryTrace
	ImageStreamTrace    *imageStreamTrace
}

type StreamAttemptState struct {
	DownstreamStarted bool
	KeepaliveSent     bool
}

type Outcome string

const (
	OutcomeSuccess                        Outcome = "success"
	OutcomeClientCanceled                 Outcome = "client_canceled"
	OutcomeUpstream429Cooldown            Outcome = "upstream_429_cooldown"
	OutcomeUpstream401Invalid             Outcome = "upstream_401_invalid"
	OutcomeUpstream401UnauthorizedDetail  Outcome = "upstream_401_unauthorized_detail"
	OutcomeUpstream401Invalidated         Outcome = "upstream_401_token_invalidated"
	OutcomeUpstream401Expired             Outcome = "upstream_401_token_expired"
	OutcomeAlphaSearch401Failover         Outcome = "alpha_search_401_account_failover"
	OutcomeUpstream400ModelCapabilityLoss Outcome = "upstream_400_model_capability_loss"
	OutcomeUpstream402Deactivated         Outcome = "upstream_402_deactivated_workspace"
	OutcomeUpstream403InactiveMember      Outcome = "upstream_403_inactive_workspace_member"
	OutcomeUpstream403TokenInactive       Outcome = "upstream_403_inactive_personal_access_token"
	OutcomeUpstream403AgentRuntimeDeleted Outcome = "upstream_403_agent_runtime_deleted"
	OutcomeUpstream403Invalid             Outcome = "upstream_403_invalid"
	OutcomeUpstream4xx                    Outcome = "upstream_4xx"
	OutcomeUpstream5xx                    Outcome = "upstream_5xx"
	OutcomeTransportError                 Outcome = "transport_error"
	OutcomeNoToken                        Outcome = "no_token"
)

func New(cfg config.Config, logger *slog.Logger, tokenManager *tokens.Manager, client *transport.Client, writer *logs.Writer, stateStore tokenStateStore, affinityStore affinity.Store) *Pipeline {
	pipeline := &Pipeline{
		cfg:       cfg,
		logger:    logger,
		tokens:    tokenManager,
		transport: client,
		logs:      writer,
		store:     stateStore,
		affinity:  affinityStore,
	}
	if repo, ok := stateStore.(codexticket.Repository); ok {
		pipeline.ticketTransport = transport.New(cfg.Upstream)
		pipeline.codexTickets = codexticket.New(repo, logger, pipeline.ticketAccounts, pipeline.probeCodexTicket)
	}
	pipeline.SetOrdinary429Cooldown(cfg.TokenPool.DefaultCooldown)
	return pipeline
}

func (p *Pipeline) SetEgressRecorder(recorder *egress.Recorder) { p.egressRecorder.Store(recorder) }
func (p *Pipeline) EgressRecorder() *egress.Recorder {
	if p == nil {
		return nil
	}
	return p.egressRecorder.Load()
}

func (p *Pipeline) SetOrdinary429Cooldown(value time.Duration) time.Duration {
	if value <= 0 {
		value = 5 * time.Minute
	}
	if p != nil {
		p.ordinary429CooldownNanos.Store(int64(value))
	}
	return value
}

func (p *Pipeline) Ordinary429Cooldown() time.Duration {
	if p == nil {
		return 5 * time.Minute
	}
	if value := time.Duration(p.ordinary429CooldownNanos.Load()); value > 0 {
		return value
	}
	return 5 * time.Minute
}

func (p *Pipeline) SetGPT6AstraLongContextPricing(enabled bool) {
	if p != nil {
		p.gpt6AstraLongContextPricing.Store(enabled)
	}
}

func (p *Pipeline) GPT6AstraLongContextPricingEnabled() bool {
	return p != nil && p.gpt6AstraLongContextPricing.Load()
}

func (p *Pipeline) AgentIdentityTaskCoordinator() *agentidentitytask.Coordinator {
	if p == nil {
		return nil
	}
	p.agentIdentityTaskMu.Lock()
	defer p.agentIdentityTaskMu.Unlock()
	if p.agentIdentityTasks != nil {
		return p.agentIdentityTasks
	}
	credentialStore, _ := p.store.(agentidentitytask.CredentialStore)
	var doer agentidentity.RequestDoer
	if p.transport != nil {
		doer = p.transport
	}
	var refresher agentidentitytask.SnapshotRefresher
	if p.tokens != nil {
		refresher = p.tokens
	}
	p.agentIdentityTasks = agentidentitytask.New(
		credentialStore,
		doer,
		p.cfg.Upstream.AgentIdentityAuthAPIURL,
		refresher,
		p.logger,
	)
	return p.agentIdentityTasks
}

func (p *Pipeline) SetOAuthClient(client oauth.Client) {
	if p == nil {
		return
	}
	p.oauthClient = client
}

func (p *Pipeline) SetTokenModelCapabilityLossHandler(handler TokenModelCapabilityLossHandler) {
	if p == nil {
		return
	}
	p.modelCapabilityLossHandler = handler
}

func (p *Pipeline) TransportStats() transport.Stats {
	return p.transport.Stats()
}

func (p *Pipeline) StateCommitFailures() int64 {
	return p.commitFailures.Load()
}

func (p *Pipeline) CloseIdleConnections() {
	if p == nil || p.transport == nil {
		return
	}
	p.transport.CloseIdleConnections()
}

func (p *Pipeline) Proxy(w http.ResponseWriter, r *http.Request, intent RequestIntent) {
	// This opaque per-caller binding is not an upstream credential.
	intent.SettlementNonce = strings.TrimSpace(r.Header.Get("X-OAIX-Settlement-Nonce"))
	releaseActiveRequest := p.trackActiveRequest(intent.OwnerUserID)
	defer releaseActiveRequest()

	started := time.Now().UTC()
	requestID := requestID(r)
	downstreamConnectionID := observability.ConnectionIDFromContext(r.Context())
	w.Header().Set("X-Request-ID", requestID)
	if downstreamConnectionID != "" {
		w.Header().Set("X-OAIX-Connection-ID", downstreamConnectionID)
	}
	bodyResult, bodyStatus, bodyMessage, err := readProxyRequestBodyWithDigest(r, p.cfg.Upstream.MaxRequestBodyBytes)
	if err != nil {
		writeJSONError(w, bodyStatus, bodyMessage)
		return
	}
	bodyBytes := bodyResult.Bytes
	document := newRequestDocument(bodyBytes, bodyResult.SHA256)
	intent = normalizeIntentDocument(intent, document)
	promptCacheContext := (*PromptCacheContext)(nil)
	deferNonRoutingPreparation := hasExplicitPromptCacheKey(document, intent)
	if deferNonRoutingPreparation {
		promptCacheContext = buildExplicitPromptCacheRoutingContext(r.Header, intent, document, p.cfg.PromptCache)
	}
	var codexFingerprintContext *CodexFingerprintContext
	var searchSessionContext *SearchSessionContext
	prepared := false
	prepareAfterClaim := func() (int, error) {
		if prepared {
			return http.StatusOK, nil
		}
		if !isAlphaSearchEndpoint(intent) && !isResponsesEndpoint(intent) {
			sanitizeReasoningContentDocument(document)
		}
		var status int
		intent, status, err = prepareUpstreamDocument(r, document, intent)
		if err != nil {
			return status, err
		}
		if promptCacheContext == nil {
			promptCacheContext = buildPromptCacheRoutingContext(r.Header, intent, document, p.cfg.PromptCache)
		}
		if err := finalizePromptCacheContext(promptCacheContext, document); err != nil {
			return http.StatusBadRequest, err
		}
		codexFingerprintContext = buildCodexFingerprintContext(r.Header, intent)
		searchSessionContext = buildSearchSessionDocument(intent, document)
		if promptCacheContext != nil && intent.Model == "" {
			intent.Model = promptCacheContext.Model
		}
		prepared = true
		return http.StatusOK, nil
	}
	if !deferNonRoutingPreparation {
		status, prepareErr := prepareAfterClaim()
		if prepareErr != nil {
			writeErrorResponse(w, intent.Stream, status, prepareErr.Error())
			return
		}
	}
	if promptCacheContext != nil && intent.Model == "" {
		intent.Model = promptCacheContext.Model
	}
	idempotencyExecution, handled := p.beginGatewayIdempotencyWithBodyDigest(w, r, intent, document.RawSHA256(), promptCacheContext, requestID)
	if handled {
		return
	}
	if idempotencyExecution != nil {
		w = idempotencyExecution.writer
		r = idempotencyExecution.request
		defer func() {
			if recovered := recover(); recovered != nil {
				idempotencyExecution.failAfterPanic()
				panic(recovered)
			}
			idempotencyExecution.finish()
		}()
	}
	timing := map[string]any{"request_body_bytes": len(bodyBytes)}
	initialSessionIDHash := promptString(promptCacheContext, func(c *PromptCacheContext) string { return shortHash(c.SessionID, 64) })
	initialSessionIDSource := promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.SessionIDSource })
	if codexFingerprintContext != nil || deferNonRoutingPreparation && codexFingerprintEligible(intent) {
		timing["codex_fingerprint_mode"] = codexFingerprintModeLabel(intent)
		timing["codex_client_session_present"] = extractClientSessionID(r.Header) != ""
		initialSessionIDHash = nil
		initialSessionIDSource = nil
	}
	if intent.ToolSearchKeyFixes > 0 {
		timing["tool_search_argument_property_names_shortened"] = intent.ToolSearchKeyFixes
		timing["tool_search_argument_property_name_limit"] = maxToolSearchArgumentPropertyNameRunes
	}
	if idempotencyExecution != nil {
		timing["idempotency_mode"] = "routing_attempt"
		timing["routing_attempt_id_hash"] = idempotencyExecution.keyHash
		timing["idempotency_generation"] = idempotencyExecution.generation
	}
	if promptCacheContext != nil {
		timing["prompt_cache_key_hash"] = promptCacheContext.PromptCacheKeyHash
		timing["prompt_cache_source"] = promptCacheContext.Source
	}
	if searchSessionContext != nil {
		timing["search_session_id_hash"] = searchSessionContext.IDHash
		timing["search_account_affinity"] = false
		timing["search_routing_mode"] = "account_failover"
	}
	if strings.TrimSpace(intent.SelectionMode) != "" {
		timing["selection_mode"] = strings.TrimSpace(intent.SelectionMode)
	}
	if intent.CallerOwnerUserID > 0 {
		timing["caller_owner_user_id"] = intent.CallerOwnerUserID
	}
	if intent.ExcludeOwnerUserID > 0 {
		timing["exclude_owner_user_id"] = intent.ExcludeOwnerUserID
	}
	if intent.TargetTokenID > 0 {
		timing["target_token_id"] = intent.TargetTokenID
	}
	if intent.Experiment {
		timing["experimental_request"] = true
	}
	if intent.RequireFast {
		timing["fast_mode_requested"] = true
		timing["service_tier"] = intent.ServiceTier
	}
	p.logs.Submit(r.Context(), store.RequestLog{
		RequestID:                     requestID,
		OwnerUserID:                   ptrInt64(intent.OwnerUserID),
		APIKeyID:                      intent.APIKeyID,
		SelectionMode:                 nullable(strings.TrimSpace(intent.SelectionMode)),
		CallerOwnerUserID:             ptrPositiveInt64(intent.CallerOwnerUserID),
		Endpoint:                      intent.Endpoint,
		Model:                         nullable(intent.Model),
		ModelName:                     nullable(intent.Model),
		IsStream:                      intent.Stream,
		StartedAt:                     started,
		ClientIP:                      nullable(clientIP(r)),
		UserAgent:                     nullable(r.UserAgent()),
		TimingSpans:                   timing,
		DownstreamConnectionID:        nullable(downstreamConnectionID),
		AttemptCount:                  0,
		RequestPayloadHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.RequestPayloadHash }),
		UpstreamPayloadHash:           promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.UpstreamPayloadHash }),
		PromptTemplateHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptTemplateHash }),
		PromptDynamicHash:             promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptDynamicHash }),
		PromptCacheSource:             promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.Source }),
		PromptCacheKeyHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheKeyHash }),
		PromptCacheRetentionRequested: promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheRetentionRequested }),
		PromptCacheRetentionSent:      promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheRetentionSent }),
		SessionIDHash:                 initialSessionIDHash,
		SessionIDSource:               initialSessionIDSource,
		PreviousResponseIDHash:        promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PreviousResponseIDHash }),
		PromptCacheTrace:              promptTrace(promptCacheContext),
	}, false)

	var excluded = make(map[int64]struct{})
	var lastErr error
	var finalStatus = http.StatusBadGateway
	var selectedTokenID *int64
	var selectedTokenOwnerID *int64
	var accountID *string
	var upstreamSessionIDHash *string
	var upstreamSessionIDSource *string
	var lastAffinityResult tokens.PromptAffinityResult
	var lastUsage *UsageMetrics
	var lastResponseID string
	var lastFirstTokenAt *time.Time
	var lastStreamDeliveryTrace *store.StreamDeliveryTrace
	var lastResponsesFailure *responsesFailureTerminal
	var lastUpstreamErrorBody []byte
	var lastUpstreamErrorHeaders http.Header
	var streamState StreamAttemptState
	var attemptsMade int
	var alphaSearch401Failovers int
	var refreshedAuthTokens = make(map[int64]struct{})
	baseTokenIntent := tokens.Intent{
		Endpoint:           intent.Endpoint,
		Model:              intent.Model,
		OwnerUserID:        intent.OwnerUserID,
		SelectionMode:      intent.SelectionMode,
		ExcludeOwnerUserID: intent.ExcludeOwnerUserID,
		TargetTokenID:      intent.TargetTokenID,
		RequireFast:        intent.RequireFast,
		RequireAlphaSearch: isAlphaSearchEndpoint(intent),
	}
	if p.codexTickets != nil && ticketIntentEligible(intent) {
		model := codexTicketModel(intent, document, bodyBytes)
		baseTokenIntent.AllowToken = func(t store.Token) bool {
			account, ok := codexTicketAccount(t)
			return !ok || p.codexTickets.Allowed(account, model)
		}
	}
	if baseTokenIntent.RequireAlphaSearch {
		timing["alpha_search_requires_direct_support"] = true
	}
	if intent.RequireFast {
		eligible, eligibilityErr := p.tokens.FastEligibleTokenIDs(r.Context(), baseTokenIntent, intent.Model, time.Now().UTC())
		baseTokenIntent.FastEligibleTokens = eligible
		timing["fast_eligible_tokens"] = len(eligible)
		if eligibilityErr != nil {
			timing["fast_eligibility_error"] = eligibilityErr.Error()
		}
	}
	if intent.Model != "" && !strings.EqualFold(strings.TrimSpace(intent.Model), "gpt-image-2") && intent.Endpoint != "/v1/images/generations" && intent.Endpoint != "/v1/images/edits" {
		eligible, eligibilityErr := p.tokens.ModelEligibleTokenIDs(r.Context(), baseTokenIntent, intent.Model, time.Now().UTC())
		baseTokenIntent.RequireModelCapability = true
		baseTokenIntent.ModelEligibleTokens = eligible
		timing["model_eligible_tokens"] = len(eligible)
		if eligibilityErr != nil {
			timing["model_eligibility_error"] = eligibilityErr.Error()
		}
	}
	maxAttempts := p.cfg.Upstream.MaxRetries
	if intent.MaxAttempts > 0 && intent.MaxAttempts < maxAttempts {
		maxAttempts = intent.MaxAttempts
	}
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		selectStarted := time.Now()
		tokenIntent := baseTokenIntent
		tokenIntent.ExcludeTokenIDs = excluded
		if promptCacheContext != nil {
			tokenIntent.PromptCacheKeyHash = promptCacheContext.PromptCacheKeyHash
		}
		claim, affinityResult, err := p.claimToken(r.Context(), tokenIntent, promptCacheContext)
		lastAffinityResult = affinityResult
		if promptCacheContext != nil && affinityResult.Result != "" {
			timing["cache_affinity_result"] = affinityResult.Result
		}
		if affinityResult.LaneIndex != nil {
			timing["cache_affinity_lane_index"] = *affinityResult.LaneIndex
		}
		if affinityResult.LaneCount > 0 {
			timing["cache_affinity_lane_count"] = affinityResult.LaneCount
		}
		timing["token_select_ms"] = int(time.Since(selectStarted).Milliseconds())
		p.recordClaimTiming(timing, claim, err)
		if err != nil {
			finalStatus = http.StatusServiceUnavailable
			lastErr = err
			p.recordNoTokenGatewayAttempt(requestID, intent, attempt, selectStarted.UTC(), err)
			break
		}
		if !prepared {
			status, prepareErr := prepareAfterClaim()
			if prepareErr != nil {
				claim.Release()
				writeErrorResponse(w, intent.Stream, status, prepareErr.Error())
				return
			}
			if codexFingerprintContext != nil {
				timing["codex_fingerprint_mode"] = codexFingerprintModeLabel(intent)
				timing["codex_client_session_present"] = codexFingerprintContext.ClientSessionID != ""
			}
			if intent.ToolSearchKeyFixes > 0 {
				timing["tool_search_argument_property_names_shortened"] = intent.ToolSearchKeyFixes
				timing["tool_search_argument_property_name_limit"] = maxToolSearchArgumentPropertyNameRunes
			}
			if searchSessionContext != nil {
				timing["search_session_id_hash"] = searchSessionContext.IDHash
				timing["search_account_affinity"] = false
				timing["search_routing_mode"] = "account_failover"
			}
		}
		selectedTokenID = ptrInt64(claim.TokenID())
		if claim.Token != nil {
			selectedTokenOwnerID = ptrInt64(claim.Token.Token.OwnerUserID)
			if isMarketplaceIntent(intent) {
				timing["marketplace_price_bps"] = claimMarketplacePriceBPS(claim)
				timing["marketplace_price_source"] = claimMarketplacePriceSource(claim)
				if claim.MarketplacePriceLocked {
					timing["marketplace_price_locked"] = true
					if claim.MarketplacePriceLockedAt != nil {
						timing["marketplace_price_locked_at"] = claim.MarketplacePriceLockedAt.UTC().Format(time.RFC3339Nano)
					}
					if claim.MarketplacePriceContractKey != "" {
						timing["marketplace_price_contract_key"] = claim.MarketplacePriceContractKey
					}
					if claim.MarketplacePriceLockStatus != "" {
						timing["marketplace_price_lock_status"] = claim.MarketplacePriceLockStatus
					}
				}
			}
		}
		accountID = claim.AccountID()
		upstreamSessionIDHash, upstreamSessionIDSource = codexFingerprintLogFields(claim, codexFingerprintContext)
		attemptStarted := time.Now()
		attemptSpec := Attempt{
			Index:                  attempt,
			RequestID:              requestID,
			Intent:                 intent,
			Claim:                  claim,
			Body:                   bodyBytes,
			Document:               document,
			StartedAt:              attemptStarted.UTC(),
			RetryCause:             classify(finalStatus, lastErr),
			PromptCache:            promptCacheContext,
			CodexFingerprint:       codexFingerprintContext,
			StreamState:            streamState,
			DownstreamConnectionID: downstreamConnectionID,
		}
		official := claim.Token != nil && claim.Token.Token.IsOpenAIKey()
		if official {
			// A preceding Codex attempt may have rewritten both bodyBytes and
			// document. Start each platform attempt from the original request.
			attemptSpec.Body = bodyResult.Bytes
			attemptSpec.Document = nil
			attemptSpec.CodexFingerprint = nil
			attemptSpec.Intent.UpstreamAccept = ""
			attemptSpec.Intent.ImageResponseFormat = ""
			attemptSpec.Intent.ResponseModelAlias = ""
			upstreamSessionIDHash, upstreamSessionIDSource = nil, nil
		}
		attemptsMade = attempt
		result, err := p.doAttempt(w, r, attemptSpec)
		if currentBody, encodeErr := document.Bytes(); encodeErr == nil {
			bodyBytes = currentBody
			timing["request_body_bytes"] = len(bodyBytes)
		}
		encryptedContentRetryStarted := time.Now()
		encryptedContentRetryCount := 0
		for !official && encryptedContentRetryCount < maxRejectedEncryptedContentRetries && !attemptSpec.Intent.Experiment && !result.Committed && !result.StreamState.DownstreamStarted {
			marker, ok := rejectedEncryptedContentMarker(intent, result.Status, err, result.ErrorBody)
			if !ok {
				break
			}
			sanitizedBody, removed, changed := sanitizeRejectedEncryptedContentBody(bodyBytes, marker)
			if !changed {
				break
			}
			retryStarted := time.Now()
			retrySpec := attemptSpec
			retrySpec.Body = sanitizedBody
			document = newRequestDocument(sanitizedBody, "")
			retrySpec.Document = document
			retrySpec.RetryCause = classify(result.Status, err)
			bodyBytes = sanitizedBody
			encryptedContentRetryCount++
			timing["rejected_encrypted_content_retry"] = true
			timing["rejected_encrypted_content_retry_count"] = encryptedContentRetryCount
			timing["rejected_encrypted_content_removed_count"] = encryptedContentRetryCount
			timing["rejected_encrypted_content_last_removed_index"] = removed.Index
			timing["rejected_encrypted_content_last_removed_type"] = removed.Type
			result, err = p.doAttempt(w, r, retrySpec)
			timing["rejected_encrypted_content_retry_last_ms"] = int(time.Since(retryStarted).Milliseconds())
			timing["rejected_encrypted_content_retry_total_ms"] = int(time.Since(encryptedContentRetryStarted).Milliseconds())
		}
		if encryptedContentRetryCount >= maxRejectedEncryptedContentRetries {
			timing["rejected_encrypted_content_retry_limit_reached"] = true
		}
		if result.StreamDeliveryTrace != nil {
			lastStreamDeliveryTrace = result.StreamDeliveryTrace
		}
		if result.ImageStreamTrace != nil {
			timing["image_stream"] = result.ImageStreamTrace
		}
		lastResponsesFailure = result.ResponsesFailure
		if result.StreamState.DownstreamStarted {
			streamState.DownstreamStarted = true
		}
		if result.StreamState.KeepaliveSent {
			streamState.KeepaliveSent = true
		}
		status := result.Status
		retry := result.Retry
		committed := result.Committed
		if result.Usage != nil {
			lastUsage = result.Usage
		}
		if result.ResponseID != "" {
			lastResponseID = result.ResponseID
		}
		if result.FirstTokenAt != nil {
			lastFirstTokenAt = result.FirstTokenAt
		}
		lastUpstreamErrorBody = nil
		lastUpstreamErrorHeaders = nil
		if result.ErrorHeaders != nil {
			lastUpstreamErrorBody = append(lastUpstreamErrorBody[:0], result.ErrorBody...)
			lastUpstreamErrorHeaders = result.ErrorHeaders.Clone()
		}
		timing["upstream_attempt_ms"] = int(time.Since(attemptStarted).Milliseconds())
		timing["upstream_attempt_count"] = attempt
		claim.Release()
		p.recordClaimReleaseTiming(timing, claim)
		finalStatus = status
		if committed {
			success := err == nil && status >= 200 && status < 400
			action := classify(status, err)
			decision := tokenFailureDecision{}
			if result.ResponsesFailure != nil && !success {
				decision = p.decideTokenFailure(r.Context(), claim, status, result, err, action, refreshedAuthTokens, timing)
			}
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, err, action, retry, decision.deactivate, decision.cooldownUntil)
			if decision.commitRequired {
				p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, decision.commitMessage, decision.deactivate, decision.cooldownUntil, p.tokenStateEventContext(requestID, intent, status, action, attemptID, claim))
				if decision.deactivate {
					p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
				}
			}
			var msg *string
			if err != nil {
				text := err.Error()
				msg = &text
			}
			observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
			p.finalLog(r.Context(), requestID, intent, started, finalStatus, success, attempt, selectedTokenID, selectedTokenOwnerID, accountID, msg, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
			if success {
				p.commitSuccess(claim.TokenID())
				p.recordPromptCacheSuccess(promptCacheContext, claim, lastResponseID)
			}
			return
		}
		if err == nil && status >= 200 && status < 400 {
			p.recordGatewayAttempt(context.Background(), attemptSpec, result, err, OutcomeSuccess, retry, false, nil)
			p.commitSuccess(claim.TokenID())
			p.recordPromptCacheSuccess(promptCacheContext, claim, lastResponseID)
			observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
			p.finalLog(r.Context(), requestID, intent, started, finalStatus, true, attempt, selectedTokenID, selectedTokenOwnerID, accountID, nil, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
			return
		}
		lastErr = err
		action := classify(status, err)
		if action == OutcomeClientCanceled {
			p.recordGatewayAttempt(context.Background(), attemptSpec, result, err, action, retry, false, nil)
			message := "client canceled"
			if err != nil {
				message = err.Error()
			}
			observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
			p.finalLog(context.Background(), requestID, intent, started, 499, false, attempt, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
			return
		}
		if isAlphaSearchEndpoint(intent) && status == http.StatusUnauthorized {
			action = OutcomeAlphaSearch401Failover
			retry = true
			result.Retry = true
			excluded[claim.TokenID()] = struct{}{}
			alphaSearch401Failovers++
			timing["alpha_search_401_failover"] = true
			timing["alpha_search_401_failover_count"] = alphaSearch401Failovers
			p.recordGatewayAttempt(context.Background(), attemptSpec, result, err, action, true, false, nil)
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsUnauthorizedDetail(status, result.ErrorBody) {
			message := `terminal upstream status 401: detail "Unauthorized"`
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream401UnauthorizedDetail, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream401UnauthorizedDetail, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if detail, ok := chatGPTAccountModelCapabilityLossDetail(status, result.ErrorBody, intent.Model); ok {
			validUntil := time.Now().UTC().Add(tokenModelCapabilityLossTTL)
			ownerUserID := int64(0)
			if claim.Token != nil {
				ownerUserID = claim.Token.Token.OwnerUserID
			}
			p.tokens.MarkTokenModelCapabilityLoss(claim.TokenID(), ownerUserID, intent.Model, validUntil)
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			result.Retry = true
			retry = true
			action = OutcomeUpstream400ModelCapabilityLoss
			lastErr = errors.New(detail)
			p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, action, true, false, nil)
			timing["token_model_capability_loss"] = true
			timing["token_model_capability_loss_token_id"] = claim.TokenID()
			p.triggerTokenModelCapabilityLoss(TokenModelCapabilityLoss{
				TokenID:     claim.TokenID(),
				OwnerUserID: ownerUserID,
				Model:       intent.Model,
				Detail:      detail,
				RequestID:   requestID,
				ValidUntil:  validUntil,
			})
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsTokenInvalidated(status, result.ErrorBody) {
			message := "terminal upstream status 401: token_invalidated"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream401Invalidated, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream401Invalidated, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsTokenExpired(status, result.ErrorBody) {
			message := "terminal upstream status 401: token_expired"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream401Expired, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream401Expired, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if isDeactivatedWorkspaceFailure(status, result.ErrorBody, err) {
			message := "terminal upstream status 402: deactivated_workspace"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream402Deactivated, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream402Deactivated, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsInactivePersonalAccessToken(status, result.ErrorBody) {
			message := "terminal upstream status 403: biscuit_baker_service_auth_credential_error_status (personal access token inactive)"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream403TokenInactive, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream403TokenInactive, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsInactiveWorkspaceMember(status, result.ErrorBody) {
			message := "terminal upstream status 403: biscuit_baker_service_auth_credential_error_status (inactive selected workspace member)"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream403InactiveMember, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream403InactiveMember, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		if upstreamerror.IsAgentRuntimeDeleted(status, result.ErrorBody) {
			message := "terminal upstream status 403: biscuit_baker_service_agent_error_status (agent runtime deleted)"
			lastErr = errors.New(message)
			attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, lastErr, OutcomeUpstream403AgentRuntimeDeleted, retry, true, nil)
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, message, true, nil, p.tokenStateEventContext(requestID, intent, status, OutcomeUpstream403AgentRuntimeDeleted, attemptID, claim))
			p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			excluded[claim.TokenID()] = struct{}{}
			if attempt < maxAttempts {
				continue
			}
			break
		}
		decision := p.decideTokenFailure(r.Context(), claim, status, result, err, action, refreshedAuthTokens, timing)
		terminalFailure := result.ResponsesFailure != nil && (!retry || attempt == maxAttempts)
		if terminalFailure {
			deliveryErr := writeResponsesFailureResponse(w, streamState.DownstreamStarted, result.ResponsesFailure, result.StreamDeliveryTrace)
			if deliveryErr != nil {
				deliveryMessage := fmt.Sprintf("%v; downstream failure delivery failed: %v", err, deliveryErr)
				err = errors.New(deliveryMessage)
				lastErr = err
			}
			result.Committed = true
		}
		attemptID := p.recordGatewayAttempt(context.Background(), attemptSpec, result, err, action, retry, decision.deactivate, decision.cooldownUntil)
		if decision.commitRequired {
			p.commitTokenError(claim.TokenID(), selectedTokenOwnerID, decision.commitMessage, decision.deactivate, decision.cooldownUntil, p.tokenStateEventContext(requestID, intent, status, action, attemptID, claim))
			if decision.deactivate {
				p.tokens.RemovePromptAffinityToken(p.affinity, claim.TokenID())
			}
		}
		if terminalFailure {
			message := result.ResponsesFailure.message
			if err != nil {
				message = err.Error()
			}
			observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
			p.finalLog(r.Context(), requestID, intent, started, finalStatus, false, attempt, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
			return
		}
		if decision.retrySameToken {
			if attempt < maxAttempts {
				continue
			}
			break
		}
		excluded[claim.TokenID()] = struct{}{}
		if !retry || attempt == maxAttempts {
			break
		}
	}
	finalAttemptCount := attemptsMade
	if len(excluded) > finalAttemptCount {
		finalAttemptCount = len(excluded)
	}
	if errors.Is(lastErr, tokens.ErrNoToken) {
		if lastResponsesFailure != nil {
			message := lastResponsesFailure.message
			status := lastResponsesFailure.status
			if deliveryErr := writeResponsesFailureResponse(w, streamState.DownstreamStarted, lastResponsesFailure, lastStreamDeliveryTrace); deliveryErr != nil {
				message = fmt.Sprintf("%s; downstream failure delivery failed: %v", message, deliveryErr)
			}
			observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
			p.finalLog(r.Context(), requestID, intent, started, status, false, finalAttemptCount, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
			return
		}
		message := "no available token"
		if isAlphaSearchEndpoint(intent) {
			message = "no alpha-search-capable token"
			w.Header().Set("Cache-Control", "no-store")
		}
		writeFinalErrorResponse(w, intent.Stream, streamState.DownstreamStarted, http.StatusServiceUnavailable, message)
		observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
		p.finalLog(r.Context(), requestID, intent, started, http.StatusServiceUnavailable, false, finalAttemptCount, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
		return
	}
	message := "upstream request failed"
	if lastErr != nil {
		message = lastErr.Error()
	}
	if isAlphaSearchEndpoint(intent) && finalStatus == http.StatusUnauthorized {
		message = "alpha search unavailable after account failover"
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-OAIX-Request-ID", requestID)
		writeFinalErrorResponse(w, false, false, http.StatusServiceUnavailable, message)
		observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
		p.finalLog(r.Context(), requestID, intent, started, http.StatusServiceUnavailable, false, finalAttemptCount, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
		return
	}
	if isAlphaSearchEndpoint(intent) && lastUpstreamErrorHeaders != nil {
		copyResponseHeaders(w.Header(), lastUpstreamErrorHeaders)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-OAIX-Request-ID", requestID)
		if selectedTokenID != nil {
			w.Header().Set("X-OAIX-Token-ID", fmt.Sprint(*selectedTokenID))
		}
		if selectedTokenOwnerID != nil {
			w.Header().Set("X-OAIX-Token-Owner-User-ID", fmt.Sprint(*selectedTokenOwnerID))
		}
		w.WriteHeader(finalStatus)
		_, _ = w.Write(lastUpstreamErrorBody)
		observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
		p.finalLog(r.Context(), requestID, intent, started, finalStatus, false, finalAttemptCount, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
		return
	}
	writeFinalErrorResponse(w, intent.Stream, streamState.DownstreamStarted, finalStatus, message)
	observeGatewayIdempotencyDelivery(timing, idempotencyExecution)
	p.finalLog(r.Context(), requestID, intent, started, finalStatus, false, finalAttemptCount, selectedTokenID, selectedTokenOwnerID, accountID, &message, timing, promptCacheContext, upstreamSessionIDHash, upstreamSessionIDSource, lastAffinityResult, lastUsage, lastResponseID, lastFirstTokenAt, downstreamConnectionID, lastStreamDeliveryTrace)
}

// ActiveRequestsForOwner counts this process's requests by caller, not token owner.
func (p *Pipeline) ActiveRequestsForOwner(ownerUserID int64) int64 {
	if p == nil || ownerUserID <= 0 {
		return 0
	}
	p.activeRequestsMu.RLock()
	defer p.activeRequestsMu.RUnlock()
	return p.activeRequestsByOwner[ownerUserID]
}

// ActiveRequests counts all requests currently tracked by this process.
func (p *Pipeline) ActiveRequests() int64 {
	if p == nil {
		return 0
	}
	p.activeRequestsMu.RLock()
	defer p.activeRequestsMu.RUnlock()
	var total int64
	for _, count := range p.activeRequestsByOwner {
		total += count
	}
	return total
}

func (p *Pipeline) trackActiveRequest(ownerUserID int64) func() {
	if p == nil || ownerUserID <= 0 {
		return func() {}
	}
	p.activeRequestsMu.Lock()
	if p.activeRequestsByOwner == nil {
		p.activeRequestsByOwner = make(map[int64]int64)
	}
	p.activeRequestsByOwner[ownerUserID]++
	p.activeRequestsMu.Unlock()
	return sync.OnceFunc(func() {
		p.activeRequestsMu.Lock()
		defer p.activeRequestsMu.Unlock()
		if p.activeRequestsByOwner[ownerUserID] <= 1 {
			delete(p.activeRequestsByOwner, ownerUserID)
		} else {
			p.activeRequestsByOwner[ownerUserID]--
		}
	})
}

func (p *Pipeline) claimToken(ctx context.Context, intent tokens.Intent, promptCacheContext *PromptCacheContext) (*tokens.Claim, tokens.PromptAffinityResult, error) {
	if promptCacheContext == nil {
		claim, err := p.tokens.Claim(ctx, intent)
		return claim, tokens.PromptAffinityResult{Result: claimReason(claim)}, err
	}
	return p.tokens.ClaimPromptAffinity(ctx, p.affinity, intent, tokens.PromptAffinityOptions{
		AffinityKey:           promptCacheContext.AffinityKey,
		PreviousResponseID:    promptCacheContext.PreviousResponseID,
		MaxLanesPerKey:        p.cfg.PromptCache.MaxLanesPerKey,
		PrimaryWait:           p.cfg.PromptCache.PrimaryWait,
		LaneWait:              p.cfg.PromptCache.LaneWait,
		PreviousOwnerWait:     p.cfg.PromptCache.PreviousOwnerWait,
		PreviousStrict:        p.cfg.PromptCache.PreviousStrict,
		GlobalFallbackEnabled: p.cfg.PromptCache.GlobalFallbackEnabled,
		LaneTTL:               p.cfg.PromptCache.LaneTTL,
		ResponseTTL:           p.cfg.PromptCache.ResponseTTL,
	})
}

type authFailureRefreshResult struct {
	Refreshed    bool
	Inconclusive bool
	Message      string
}

func (p *Pipeline) refreshAccessTokenAfterAuthFailure(parent context.Context, claim *tokens.Claim, alreadyRefreshed bool) authFailureRefreshResult {
	if p == nil || claim == nil || claim.Token == nil {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: token credentials unavailable",
		}
	}
	token := claim.Token.Token
	if token.IsAccessTokenOnly() {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: access-token-only credential cannot refresh",
		}
	}
	if alreadyRefreshed {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure after oauth access refresh",
		}
	}
	refreshToken := strings.TrimSpace(token.RefreshToken)
	if refreshToken == "" {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: no refresh token",
		}
	}
	if p.oauthClient == nil {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: oauth refresh unavailable",
		}
	}
	updater, ok := p.store.(tokenSecretUpdater)
	if !ok || updater == nil {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: oauth refresh persistence unavailable",
		}
	}

	ctx, cancel := context.WithTimeout(parent, authFailureRefreshTimeout)
	defer cancel()
	result, err := p.refreshOAuthToken(ctx, token.ID, refreshToken)
	if err != nil {
		detail := err.Error()
		status := oauth.RefreshErrorStatus(detail)
		if oauth.IsPermanentlyInvalidRefreshTokenError(status, detail) {
			return authFailureRefreshResult{
				Message: "terminal upstream auth failure: refresh token invalid",
			}
		}
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: oauth refresh inconclusive: " + truncateDetail(detail, 240),
		}
	}

	expiresAt := (*time.Time)(nil)
	if result.ExpiresIn > 0 {
		expires := time.Now().UTC().Add(time.Duration(result.ExpiresIn) * time.Second)
		expiresAt = &expires
	}
	if err := updater.UpdateTokenSecret(ctx, store.TokenSecretUpdate{
		TokenID:                token.ID,
		AccessToken:            result.AccessToken,
		RefreshToken:           result.RefreshToken,
		IDToken:                result.IDToken,
		ExpiresAt:              expiresAt,
		AccountID:              result.AccountID,
		Email:                  result.Email,
		PlanType:               result.PlanType,
		PreserveActivation:     true,
		RequireCredentialMatch: true,
		ExpectedAccessToken:    token.AccessToken,
		ExpectedRefreshToken:   token.RefreshToken,
	}); err != nil {
		return authFailureRefreshResult{
			Inconclusive: true,
			Message:      "non-terminal upstream auth failure: oauth refresh persist failed: " + truncateDetail(err.Error(), 240),
		}
	}
	p.refreshTokenSnapshotsAfterSecretUpdate(ctx, token.OwnerUserID)
	if p.logger != nil {
		p.logger.Info("oauth access token refreshed after upstream auth failure", "token_id", token.ID, "owner_user_id", token.OwnerUserID)
	}
	return authFailureRefreshResult{Refreshed: true}
}

func (p *Pipeline) refreshOAuthToken(ctx context.Context, tokenID int64, refreshToken string) (oauth.RefreshResult, error) {
	ctx = egress.ForToken(ctx, p.store, tokenID)
	clientID := ""
	if source, ok := p.store.(tokenOAuthClientIDStore); ok && source != nil {
		if value, err := source.TokenOAuthClientID(ctx, tokenID); err == nil {
			clientID = strings.TrimSpace(value)
		} else if p.logger != nil {
			p.logger.Warn("token oauth client id lookup failed; using default client id", "token_id", tokenID, "error", err)
		}
	}
	if clientID != "" {
		if refresher, ok := p.oauthClient.(oauth.ClientIDRefresher); ok {
			return refresher.RefreshWithClientID(ctx, refreshToken, clientID)
		}
	}
	return p.oauthClient.Refresh(ctx, refreshToken)
}

func (p *Pipeline) refreshTokenSnapshotsAfterSecretUpdate(ctx context.Context, ownerUserID int64) {
	if p == nil || p.tokens == nil {
		return
	}
	if err := p.tokens.Refresh(ctx); err != nil && p.logger != nil {
		p.logger.Warn("token snapshot refresh after oauth access refresh failed", "owner_user_id", ownerUserID, "error", err)
	}
	if ownerUserID > 0 {
		if err := p.tokens.RefreshOwner(ctx, ownerUserID); err != nil && p.logger != nil {
			p.logger.Warn("owner token snapshot refresh after oauth access refresh failed", "owner_user_id", ownerUserID, "error", err)
		}
	}
}

func authFailureCooldownUntil() *time.Time {
	until := time.Now().UTC().Add(authFailureCooldown)
	return &until
}

func truncateDetail(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	return value[:limit] + "..."
}

func (p *Pipeline) agentIdentityForClaim(claim *tokens.Claim) (agentidentity.Credentials, bool) {
	if p == nil || claim == nil {
		return agentidentity.Credentials{}, false
	}
	claimCredentials := claim.AgentIdentity()
	if claimCredentials == nil {
		p.agentIdentityCredentials.Delete(claim.TokenID())
		return agentidentity.Credentials{}, false
	}
	if cached, ok := p.agentIdentityCredentials.Load(claim.TokenID()); ok {
		if entry, valid := cached.(agentIdentityCredentialCacheEntry); valid {
			if entry.TokenUpdatedAt.Equal(claim.Token.Token.UpdatedAt) &&
				entry.Credentials.RuntimeID == claimCredentials.RuntimeID &&
				entry.Credentials.PrivateKey == claimCredentials.PrivateKey {
				return entry.Credentials, true
			}
		}
		p.agentIdentityCredentials.Delete(claim.TokenID())
	}
	return *claimCredentials, true
}

func (p *Pipeline) authorizationForClaim(ctx context.Context, claim *tokens.Claim) (string, error) {
	credentials, ok := p.agentIdentityForClaim(claim)
	if !ok {
		return "Bearer " + claim.AccessToken(), nil
	}
	if strings.TrimSpace(credentials.TaskID) == "" {
		var err error
		credentials, err = p.recoverAgentIdentityTask(ctx, claim, "")
		if err != nil {
			return "", err
		}
	}
	return credentials.BuildAssertion(time.Now())
}

func (p *Pipeline) recoverAgentIdentityTask(parent context.Context, claim *tokens.Claim, expectedTaskID string) (agentidentity.Credentials, error) {
	if p == nil || claim == nil || claim.TokenID() <= 0 {
		return agentidentity.Credentials{}, errors.New("agent identity claim is unavailable")
	}
	coordinator := p.AgentIdentityTaskCoordinator()
	if coordinator == nil {
		return agentidentity.Credentials{}, errors.New("agent identity task coordinator is unavailable")
	}
	result, err := coordinator.Recover(parent, claim.TokenID(), claim.Token.Token.OwnerUserID, expectedTaskID)
	if err != nil {
		return agentidentity.Credentials{}, err
	}
	credentials := result.Credentials
	p.agentIdentityCredentials.Store(claim.TokenID(), agentIdentityCredentialCacheEntry{
		Credentials: credentials, TokenUpdatedAt: claim.Token.Token.UpdatedAt,
	})
	return credentials, nil
}

func (p *Pipeline) recordClaimTiming(timing map[string]any, claim *tokens.Claim, err error) {
	if timing == nil {
		return
	}
	if err != nil {
		timing["token_claim_error"] = err.Error()
	}
	if claim == nil {
		return
	}
	telemetry := claim.Telemetry
	timing["token_claim_id"] = telemetry.ClaimID
	timing["token_claim_reason"] = telemetry.Reason
	timing["token_claim_snapshot_scope"] = telemetry.SnapshotScope
	timing["token_claim_snapshot_version"] = telemetry.SnapshotVersion
	timing["token_claim_snapshot_age_ms"] = telemetry.SnapshotAgeMs
	timing["token_claim_ready_tokens"] = telemetry.SnapshotReadyTokens
	timing["token_claim_active_cap"] = telemetry.ActiveCap
	timing["token_claim_active_before"] = telemetry.ActiveBefore
	timing["token_claim_active_after"] = telemetry.ActiveAfter
	timing["token_claim_candidate_count"] = telemetry.CandidateCount
	timing["token_claim_selected_at"] = telemetry.SelectedAt
}

func (p *Pipeline) recordClaimReleaseTiming(timing map[string]any, claim *tokens.Claim) {
	if timing == nil || claim == nil {
		return
	}
	telemetry := claim.Telemetry
	if telemetry.ReleasedAt != nil {
		timing["token_claim_released_at"] = telemetry.ReleasedAt
	}
	if telemetry.HeldMs != nil {
		timing["token_claim_held_ms"] = *telemetry.HeldMs
	}
	if telemetry.ActiveAfterRelease != nil {
		timing["token_claim_active_after_release"] = *telemetry.ActiveAfterRelease
	}
}

func (p *Pipeline) codexRequest(r *http.Request, attempt Attempt) (*http.Request, AttemptResult, error) {
	upstreamURL, err := p.upstreamURL(attempt.Intent)
	if err != nil {
		return nil, AttemptResult{Status: http.StatusBadGateway}, err
	}
	attempt.UpstreamURL = upstreamURL
	fingerprintIDs := resolveCodexFingerprintIDs(attempt.Claim, attempt.CodexFingerprint)
	upstreamBody := attempt.Body
	if attempt.Document != nil {
		if err := applyCodexFingerprintDocument(attempt.Document, fingerprintIDs); err != nil {
			return nil, AttemptResult{Status: http.StatusBadGateway}, err
		}
		var err error
		upstreamBody, err = attempt.Document.Bytes()
		if err != nil {
			return nil, AttemptResult{Status: http.StatusBadGateway}, err
		}
	} else {
		var err error
		upstreamBody, err = applyCodexFingerprintBody(attempt.Body, fingerprintIDs)
		if err != nil {
			return nil, AttemptResult{Status: http.StatusBadGateway}, err
		}
	}
	completePromptCacheContext(attempt.PromptCache, upstreamBody)
	req, err := http.NewRequestWithContext(r.Context(), attempt.Method, upstreamURL, bytes.NewReader(upstreamBody))
	if err != nil {
		return nil, AttemptResult{Status: http.StatusBadGateway}, err
	}
	copyProxyHeaders(req.Header, r.Header)
	if strings.TrimSpace(attempt.Intent.UpstreamUserAgent) != "" {
		req.Header.Set("User-Agent", strings.TrimSpace(attempt.Intent.UpstreamUserAgent))
	}
	if strings.TrimSpace(attempt.Intent.UpstreamOriginator) != "" {
		req.Header.Set("Originator", strings.TrimSpace(attempt.Intent.UpstreamOriginator))
	}
	if attempt.Intent.CloseUpstreamConnection {
		req.Close = true
		req.Header.Set("Connection", "close")
	}
	if attempt.Intent.DisableUpstreamCompression {
		req.Header.Set("Accept-Encoding", "identity")
	}
	req.Header.Set("X-Request-ID", attempt.RequestID)
	authorization, err := p.authorizationForClaim(r.Context(), attempt.Claim)
	if err != nil {
		return nil, AttemptResult{Status: http.StatusBadGateway, Retry: true}, fmt.Errorf("prepare upstream authorization: %w", err)
	}
	req.Header.Set("Authorization", authorization)
	if accountID := attempt.Claim.AccountID(); accountID != nil && strings.TrimSpace(*accountID) != "" {
		req.Header.Set("ChatGPT-Account-ID", strings.TrimSpace(*accountID))
	} else {
		req.Header.Del("ChatGPT-Account-ID")
	}
	if credentials, ok := p.agentIdentityForClaim(attempt.Claim); ok && credentials.FedRAMP {
		req.Header.Set("X-OpenAI-FedRAMP", "true")
	} else {
		req.Header.Del("X-OpenAI-FedRAMP")
	}
	req.Header.Set("Content-Type", contentType(firstNonEmpty(attempt.Intent.UpstreamContentType, r.Header.Get("Content-Type"))))
	if attempt.Intent.UpstreamAccept != "" {
		req.Header.Set("Accept", attempt.Intent.UpstreamAccept)
	}
	if attempt.PromptCache != nil && attempt.PromptCache.SessionID != "" {
		req.Header.Set("Session_id", attempt.PromptCache.SessionID)
	}
	applyCodexFingerprintHeaders(req.Header, fingerprintIDs)
	if err := p.applyCodexTicket(attempt, req.Header); err != nil {
		return nil, AttemptResult{Status: http.StatusServiceUnavailable, Retry: true}, err
	}
	return req, AttemptResult{}, nil
}

func (p *Pipeline) doAttempt(w http.ResponseWriter, r *http.Request, attempt Attempt) (attemptResult AttemptResult, attemptErr error) {
	recorder := p.EgressRecorder()
	ctx, trace := recorder.Begin(r.Context(), r.Header, attempt.RequestID, attempt.Index, attempt.Claim.TokenID())
	r = r.WithContext(ctx)
	if trace != nil {
		defer func() {
			trace.ObserveDownstreamHeaders(w.Header())
			recorder.Finish(trace, ctx, attemptResult.Status, attemptResult.Committed, attemptResult.StreamState.DownstreamStarted || attempt.StreamState.DownstreamStarted, attemptResult.Retry, attemptErr)
		}()
	}
	r = r.WithContext(egress.ForToken(r.Context(), p.store, attempt.Claim.TokenID()))
	attempt.Method = attempt.Intent.Method
	if attempt.Method == "" {
		attempt.Method = http.MethodPost
	}
	official := attempt.Claim.Token != nil && attempt.Claim.Token.Token.IsOpenAIKey()
	var req *http.Request
	var err error
	bridgeChat := !official && p.chatViaResponses(attempt.Intent)
	var includeUsage bool
	if bridgeChat {
		includeUsage, err = prepareChatAttempt(&attempt)
		if err != nil {
			return AttemptResult{Status: http.StatusBadRequest}, err
		}
	}
	if official {
		req, err = openAIRequest(r, attempt)
		if err != nil {
			return AttemptResult{Status: http.StatusBadRequest}, err
		}
	} else {
		req, attemptResult, err = p.codexRequest(r, attempt)
		if err != nil {
			return attemptResult, err
		}
	}
	resp, err := p.transport.DoWithOptions(r.Context(), req, transport.RequestOptions{
		RejectRedirects: official,
		ForceHTTP1:      attempt.Intent.ForceUpstreamHTTP1,
		CloseConnection: attempt.Intent.CloseUpstreamConnection,
	})
	if err != nil {
		return AttemptResult{Status: http.StatusBadGateway, Retry: true}, err
	}
	defer resp.Body.Close()
	p.observeCodexTicket(attempt, resp)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		detail, raw := readUpstreamError(resp.Body)
		if official {
			raw = []byte(openai.RedactAPIKey(string(raw), attempt.Claim.AccessToken()))
			detail = openai.RedactAPIKey(detail, attempt.Claim.AccessToken())
		}
		if credentials, ok := p.agentIdentityForClaim(attempt.Claim); ok {
			raw = agentidentity.RedactSensitiveBody(raw, credentials)
			detail = decodeUpstreamErrorBytes(raw)
		}
		retry := resp.StatusCode == http.StatusUnauthorized ||
			resp.StatusCode == http.StatusForbidden ||
			resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode >= 500
		errorHeaders := make(http.Header)
		copyResponseHeaders(errorHeaders, resp.Header)
		return AttemptResult{Status: resp.StatusCode, Retry: retry, ErrorBody: raw, ErrorHeaders: errorHeaders}, fmt.Errorf("%s", detail)
	}
	if isAlphaSearchEndpoint(attempt.Intent) {
		return p.writeAlphaSearchJSONResponse(w, resp, attempt)
	}
	// A successful HTTP status can still fail during body collection or SSE
	// preflight. Roll back this attempt's headers only while nothing has been
	// sent, preserving the gateway's original headers and their multiple values.
	before := w.Header().Clone()
	defer func() {
		if attemptResult.Committed || attemptResult.StreamState.DownstreamStarted || attempt.StreamState.DownstreamStarted {
			return
		}
		headers := w.Header()
		for key := range headers {
			if _, existed := before[key]; !existed {
				delete(headers, key)
			}
		}
		for key, values := range before {
			headers[key] = values
		}
	}()
	p.copySuccessResponseHeaders(w, resp, attempt)
	if bridgeChat {
		return p.writeChatResponses(w, resp, attempt, includeUsage)
	}
	if attempt.Intent.ImageResponseFormat != "" {
		if attempt.Intent.Stream {
			return p.streamImageResponse(w, resp, attempt)
		}
		return p.writeImageJSONResponse(w, resp, attempt)
	}
	if (isSSE(resp.Header.Get("Content-Type")) || attempt.Intent.UpstreamAccept == "text/event-stream") && !attempt.Intent.Stream {
		return p.writeResponsesJSONFromSSE(w, resp, attempt)
	}
	if isSSE(resp.Header.Get("Content-Type")) || attempt.Intent.Stream {
		return p.streamResponsesWithPreflight(w, resp, attempt)
	}
	if p.settlementReceiptEnabled(attempt) {
		return p.writeSettlementJSON(w, resp, attempt)
	}
	w.WriteHeader(resp.StatusCode)
	if supportsUsageMetrics(attempt.Intent.Endpoint) {
		capture := newUsageBodyCapture(p.cfg.Upstream.NonStreamMaxResponseBytes)
		_, copyErr := io.Copy(w, io.TeeReader(resp.Body, capture))
		result := AttemptResult{Status: resp.StatusCode, Committed: true}
		if !capture.Truncated() {
			result.Usage, result.ResponseID = extractResponseMetrics(capture.Bytes(), attempt.Intent.Model, attempt.Intent.RequireFast, p.GPT6AstraLongContextPricingEnabled())
		}
		if copyErr != nil {
			return result, copyErr
		}
		return result, nil
	}
	_, copyErr := io.Copy(w, resp.Body)
	result := AttemptResult{Status: resp.StatusCode, Committed: true}
	if copyErr != nil {
		return result, copyErr
	}
	return result, nil
}

func (p *Pipeline) copySuccessResponseHeaders(w http.ResponseWriter, resp *http.Response, attempt Attempt) {
	// A keepalive may already have committed headers on an earlier attempt.
	// Later attempts must not append headers that cannot be sent on the wire.
	if attempt.StreamState.DownstreamStarted {
		return
	}
	copyResponseHeaders(w.Header(), resp.Header)
	w.Header().Set("X-OAIX-Request-ID", attempt.RequestID)
	if p.settlementReceiptEnabled(attempt) {
		w.Header().Set("X-OAIX-Attribution-Contract", "receipt-v1")
	}
	w.Header().Set("X-OAIX-Token-ID", fmt.Sprint(attempt.Claim.TokenID()))
	if attempt.Claim == nil || attempt.Claim.Token == nil {
		return
	}
	w.Header().Set("X-OAIX-Token-Owner-User-ID", fmt.Sprint(attempt.Claim.Token.Token.OwnerUserID))
	if !isMarketplaceIntent(attempt.Intent) || isAlphaSearchEndpoint(attempt.Intent) {
		return
	}
	w.Header().Set("X-OAIX-Selection-Mode", "marketplace")
	w.Header().Set("X-OAIX-Marketplace-Price-BPS", fmt.Sprint(claimMarketplacePriceBPS(attempt.Claim)))
	w.Header().Set("X-OAIX-Marketplace-Price-Source", claimMarketplacePriceSource(attempt.Claim))
	w.Header().Set("X-OAIX-Marketplace-Price-Locked", strconv.FormatBool(attempt.Claim.MarketplacePriceLocked))
	if attempt.Claim.MarketplacePriceLockedAt != nil {
		w.Header().Set("X-OAIX-Marketplace-Price-Locked-At", attempt.Claim.MarketplacePriceLockedAt.UTC().Format(time.RFC3339Nano))
	}
	if attempt.Claim.MarketplacePriceContractKey != "" {
		w.Header().Set("X-OAIX-Marketplace-Contract-Key", attempt.Claim.MarketplacePriceContractKey)
	}
}

func (p *Pipeline) writeAlphaSearchJSONResponse(w http.ResponseWriter, resp *http.Response, attempt Attempt) (AttemptResult, error) {
	w.Header().Set("Cache-Control", "no-store")
	limit := p.cfg.Upstream.NonStreamMaxResponseBytes
	if limit <= 0 {
		limit = 64 * 1024 * 1024
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "failed to read alpha search response")
		return AttemptResult{Status: http.StatusBadGateway, Committed: true}, err
	}
	if int64(len(raw)) > limit {
		err = errors.New("alpha search response body too large")
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return AttemptResult{Status: http.StatusBadGateway, Committed: true}, err
	}
	if err = validateAlphaSearchResponse(raw); err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return AttemptResult{Status: http.StatusBadGateway, Committed: true}, err
	}
	p.copySuccessResponseHeaders(w, resp, attempt)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(resp.StatusCode)
	_, err = w.Write(raw)
	return AttemptResult{Status: resp.StatusCode, Committed: true}, err
}

func validateAlphaSearchResponse(raw []byte) error {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(raw), &payload); err != nil || payload == nil {
		return errors.New("upstream returned an invalid alpha search JSON response")
	}
	outputRaw, ok := payload["output"]
	if !ok {
		return errors.New("upstream alpha search response is missing string output")
	}
	var output string
	if err := json.Unmarshal(outputRaw, &output); err != nil {
		return errors.New("upstream alpha search response is missing string output")
	}
	if encryptedRaw, ok := payload["encrypted_output"]; ok && string(bytes.TrimSpace(encryptedRaw)) != "null" {
		var encrypted string
		if err := json.Unmarshal(encryptedRaw, &encrypted); err != nil {
			return errors.New("upstream alpha search response has invalid encrypted_output")
		}
	}
	return nil
}

func supportsUsageMetrics(endpoint string) bool {
	switch endpoint {
	case "/v1/responses", "/v1/responses/compact", "/v1/chat/completions":
		return true
	default:
		return false
	}
}

func isMarketplaceIntent(intent RequestIntent) bool {
	switch strings.ToLower(strings.TrimSpace(intent.SelectionMode)) {
	case "marketplace", "marketplace-priced":
		return true
	default:
		return false
	}
}

func claimMarketplacePriceBPS(claim *tokens.Claim) int {
	if claim != nil && claim.MarketplacePriceLocked {
		value := claim.MarketplacePriceBPS
		if value < 0 {
			return 0
		}
		if value > store.MaxMarketplacePriceBPS {
			return store.MaxMarketplacePriceBPS
		}
		return value
	}
	if claim == nil || claim.Token == nil || claim.Token.Token.MarketplacePriceBPS == nil {
		return store.DefaultMarketplacePriceBPS
	}
	value := *claim.Token.Token.MarketplacePriceBPS
	if value < 0 {
		return 0
	}
	if value > store.MaxMarketplacePriceBPS {
		return store.MaxMarketplacePriceBPS
	}
	return value
}

func claimMarketplacePriceSource(claim *tokens.Claim) string {
	if claim != nil && claim.MarketplacePriceLocked && strings.TrimSpace(claim.MarketplacePriceSource) != "" {
		return strings.TrimSpace(claim.MarketplacePriceSource)
	}
	if claim == nil || claim.Token == nil {
		return "owner_default"
	}
	source := strings.TrimSpace(claim.Token.Token.MarketplacePriceSource)
	if source == "" {
		return "owner_default"
	}
	return source
}

func (p *Pipeline) upstreamURL(intent RequestIntent) (string, error) {
	endpoint := intent.Endpoint
	if intent.UpstreamEndpoint != "" {
		endpoint = intent.UpstreamEndpoint
	}
	if endpoint == "/v1/chat/completions" && strings.TrimSpace(p.cfg.Upstream.ChatCompletionsURL) != "" {
		return p.cfg.Upstream.ChatCompletionsURL, nil
	}
	base := strings.TrimSpace(p.cfg.Upstream.ResponsesURL)
	if base == "" {
		return "", errors.New("CODEX_BASE_URL is empty")
	}
	if endpoint == alphaSearchEndpoint {
		return alphaSearchUpstreamURL(base)
	}
	if intent.Compact && !strings.HasSuffix(base, "/compact") {
		return strings.TrimRight(base, "/") + "/compact", nil
	}
	if intent.UpstreamSuffix != "" {
		return strings.TrimRight(base, "/") + "/" + strings.TrimLeft(intent.UpstreamSuffix, "/"), nil
	}
	if endpoint == "/v1/chat/completions" {
		parsed, err := url.Parse(base)
		if err != nil {
			return "", err
		}
		parsed.Path = strings.TrimRight(strings.TrimSuffix(parsed.Path, "/responses"), "/") + "/chat/completions"
		return parsed.String(), nil
	}
	return base, nil
}

func alphaSearchUpstreamURL(base string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(base))
	if err != nil {
		return "", err
	}
	path := strings.TrimRight(parsed.Path, "/")
	switch {
	case strings.HasSuffix(path, "/alpha/search"):
		parsed.Path = path
	case strings.HasSuffix(path, "/responses/compact"):
		parsed.Path = strings.TrimSuffix(path, "/responses/compact") + "/alpha/search"
	case strings.HasSuffix(path, "/responses"):
		parsed.Path = strings.TrimSuffix(path, "/responses") + "/alpha/search"
	default:
		return "", fmt.Errorf("CODEX_BASE_URL must end with /responses for %s", alphaSearchEndpoint)
	}
	parsed.RawPath = ""
	return parsed.String(), nil
}

func classify(status int, err error) Outcome {
	if err != nil && errors.Is(err, context.Canceled) {
		return OutcomeClientCanceled
	}
	switch status {
	case http.StatusTooManyRequests:
		return OutcomeUpstream429Cooldown
	case http.StatusUnauthorized:
		return OutcomeUpstream401Invalid
	case http.StatusForbidden:
		return OutcomeUpstream403Invalid
	}
	if status >= 500 {
		return OutcomeUpstream5xx
	}
	if status >= 400 {
		return OutcomeUpstream4xx
	}
	if err != nil {
		return OutcomeTransportError
	}
	return OutcomeSuccess
}

type tokenFailureDecision struct {
	deactivate     bool
	cooldownUntil  *time.Time
	commitMessage  string
	commitRequired bool
	retrySameToken bool
}

func (p *Pipeline) decideTokenFailure(
	ctx context.Context,
	claim *tokens.Claim,
	status int,
	result AttemptResult,
	err error,
	action Outcome,
	refreshedAuthTokens map[int64]struct{},
	timing map[string]any,
) tokenFailureDecision {
	decision := tokenFailureDecision{}
	if action == OutcomeUpstream401Invalid || action == OutcomeUpstream403Invalid {
		if claim.Token != nil && claim.Token.Token.IsOpenAIKey() {
			decision.commitRequired = true
			decision.deactivate = status == http.StatusUnauthorized && errorCodeFromBody(result.ErrorBody) == "invalid_api_key"
			if !decision.deactivate {
				decision.cooldownUntil = authFailureCooldownUntil()
			}
			decision.commitMessage = fmt.Sprintf("OpenAI API authentication failed (HTTP %d)", status)
			return decision
		}
		_, alreadyRefreshed := refreshedAuthTokens[claim.TokenID()]
		if credentials, isAgentIdentity := p.agentIdentityForClaim(claim); isAgentIdentity {
			if action == OutcomeUpstream401Invalid && agentidentity.IsInvalidTaskResponse(status, result.ErrorBody) {
				if alreadyRefreshed {
					decision.cooldownUntil = authFailureCooldownUntil()
					decision.commitRequired = true
					decision.commitMessage = "non-terminal upstream auth failure after agent identity task recovery"
					return decision
				}
				if _, recoverErr := p.recoverAgentIdentityTask(ctx, claim, credentials.TaskID); recoverErr == nil {
					refreshedAuthTokens[claim.TokenID()] = struct{}{}
					decision.retrySameToken = true
					timing["agent_identity_task_recovered"] = true
					return decision
				} else {
					decision.cooldownUntil = authFailureCooldownUntil()
					decision.commitRequired = true
					decision.commitMessage = "non-terminal upstream auth failure: agent identity task recovery failed: " + truncateDetail(recoverErr.Error(), 240)
					return decision
				}
			}
			decision.deactivate = true
			decision.commitRequired = true
			decision.commitMessage = fmt.Sprintf("terminal agent identity upstream status %d", status)
			return decision
		}
		if status == http.StatusUnauthorized && p.cfg.Recovery401.Enabled && claim.Token != nil && claim.Token.Token.PlanType != nil && *claim.Token.Token.PlanType == recovery.EligiblePlan {
			decision.deactivate = true
			decision.commitRequired = true
			decision.commitMessage = "upstream 401: awaiting website OAuth recovery"
			if bytes.Contains(bytes.ToLower(result.ErrorBody), []byte("account_deactivated")) {
				decision.commitMessage = "upstream 401: account_deactivated"
			}
			return decision
		}
		refreshResult := p.refreshAccessTokenAfterAuthFailure(ctx, claim, alreadyRefreshed)
		switch {
		case refreshResult.Refreshed:
			refreshedAuthTokens[claim.TokenID()] = struct{}{}
			decision.retrySameToken = true
			timing["oauth_refresh_on_auth_failure"] = true
		case refreshResult.Inconclusive:
			decision.cooldownUntil = authFailureCooldownUntil()
			decision.commitRequired = true
			decision.commitMessage = refreshResult.Message
			if decision.commitMessage == "" {
				decision.commitMessage = fmt.Sprintf("non-terminal upstream status %d after oauth refresh check", status)
			}
		default:
			decision.deactivate = true
			decision.commitRequired = true
			decision.commitMessage = refreshResult.Message
			if decision.commitMessage == "" {
				decision.commitMessage = fmt.Sprintf("terminal upstream status %d", status)
			}
		}
		return decision
	}
	if action == OutcomeUpstream429Cooldown {
		now := time.Now().UTC()
		usageLimitFallback := p.cfg.TokenPool.DefaultCooldown
		if usageLimitFallback <= 0 {
			usageLimitFallback = 5 * time.Minute
		}
		decision.cooldownUntil = cooldown.UsageLimitUntil(status, result.ErrorBody, now, usageLimitFallback)
		decision.commitMessage = "upstream 429 cooldown"
		if decision.cooldownUntil == nil {
			fallback := p.Ordinary429Cooldown()
			until := now.Add(fallback)
			decision.cooldownUntil = &until
		} else {
			decision.commitMessage = "upstream usage limit cooldown"
		}
		decision.commitRequired = true
		return decision
	}
	// Generic upstream 5xx and transport failures are request-scoped signals, not
	// evidence that the selected account is unhealthy. The retry loop excludes the
	// token from the current request before selecting another one, while leaving it
	// available to unrelated requests. Persisting a token cooldown here lets a
	// provider-wide overload skew the pool toward whichever token happened not to
	// fail first.
	return decision
}

func isDeactivatedWorkspaceFailure(status int, raw []byte, err error) bool {
	if status != http.StatusPaymentRequired {
		return false
	}
	if bytes.Contains(bytes.ToLower(raw), []byte("deactivated_workspace")) {
		return true
	}
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "deactivated_workspace")
}

func chatGPTAccountModelCapabilityLossDetail(status int, raw []byte, model string) (string, bool) {
	model = strings.ToLower(strings.TrimSpace(model))
	if status != http.StatusBadRequest || model == "" {
		return "", false
	}
	detail := strings.TrimSpace(decodeUpstreamErrorBytes(raw))
	expected := fmt.Sprintf("The '%s' model is not supported when using Codex with a ChatGPT account.", model)
	if detail == expected {
		return detail, true
	}
	matched := false
	_ = sse.NewParser(len(raw)+1).Parse(context.Background(), bytes.NewReader(raw), func(event sse.Event) error {
		if strings.TrimSpace(decodeUpstreamErrorBytes(event.Data)) == expected {
			matched = true
		}
		return nil
	})
	if matched {
		return expected, true
	}
	return detail, false
}

func (p *Pipeline) triggerTokenModelCapabilityLoss(loss TokenModelCapabilityLoss) {
	if p == nil || p.modelCapabilityLossHandler == nil {
		return
	}
	handler := p.modelCapabilityLossHandler
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), tokenModelCapabilityRefreshTimeout)
		defer cancel()
		if err := handler(ctx, loss); err != nil && p.logger != nil {
			p.logger.Warn(
				"token model capability loss handling failed",
				"token_id", loss.TokenID,
				"owner_user_id", loss.OwnerUserID,
				"model", loss.Model,
				"request_id", loss.RequestID,
				"error", err,
			)
		}
	}()
}

func (p *Pipeline) commitSuccess(tokenID int64) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := p.withCommitRetry(ctx, func(ctx context.Context) error {
			return p.store.MarkTokenSuccess(ctx, tokenID)
		}); err != nil {
			p.commitFailures.Add(1)
			if p.logger != nil {
				p.logger.Warn("mark token success failed", "token_id", tokenID, "error", err)
			}
		}
	}()
}

func (p *Pipeline) recordNoTokenGatewayAttempt(requestID string, intent RequestIntent, attemptIndex int, started time.Time, err error) *int64 {
	finished := time.Now().UTC()
	duration := int(finished.Sub(started).Milliseconds())
	item := store.GatewayRequestAttempt{
		RequestID:           requestID,
		AttemptIndex:        attemptIndex,
		OwnerUserID:         intent.OwnerUserID,
		SelectionMode:       nullable(strings.TrimSpace(intent.SelectionMode)),
		CallerOwnerUserID:   ptrPositiveInt64(intent.CallerOwnerUserID),
		ExcludeOwnerUserID:  ptrPositiveInt64(intent.ExcludeOwnerUserID),
		Endpoint:            intent.Endpoint,
		Model:               nullable(intent.Model),
		StartedAt:           started,
		FinishedAt:          &finished,
		DurationMs:          &duration,
		StatusCode:          ptrInt(http.StatusServiceUnavailable),
		Success:             boolPtr(false),
		Retry:               boolPtr(false),
		Outcome:             string(OutcomeNoToken),
		ErrorCode:           nullable(string(OutcomeNoToken)),
		ErrorMessageExcerpt: errorExcerpt(err),
	}
	return p.insertGatewayAttempt(item)
}

func (p *Pipeline) recordGatewayAttempt(ctx context.Context, attempt Attempt, result AttemptResult, err error, outcome Outcome, retry bool, deactivated bool, cooldownUntil *time.Time) *int64 {
	finished := time.Now().UTC()
	started := attempt.StartedAt
	if started.IsZero() {
		started = finished
	}
	duration := int(finished.Sub(started).Milliseconds())
	success := err == nil && result.Status >= 200 && result.Status < 400
	item := store.GatewayRequestAttempt{
		RequestID:           attempt.RequestID,
		AttemptIndex:        attempt.Index,
		OwnerUserID:         attempt.Intent.OwnerUserID,
		SelectionMode:       nullable(strings.TrimSpace(attempt.Intent.SelectionMode)),
		CallerOwnerUserID:   ptrPositiveInt64(attempt.Intent.CallerOwnerUserID),
		ExcludeOwnerUserID:  ptrPositiveInt64(attempt.Intent.ExcludeOwnerUserID),
		Endpoint:            attempt.Intent.Endpoint,
		Model:               nullable(attempt.Intent.Model),
		StartedAt:           started,
		FinishedAt:          &finished,
		DurationMs:          &duration,
		StatusCode:          ptrInt(result.Status),
		Success:             &success,
		Retry:               &retry,
		Outcome:             string(outcome),
		Deactivated:         deactivated,
		CooldownUntil:       cooldownUntil,
		ErrorCode:           attemptErrorCode(result.Status, result.ErrorBody, err, outcome),
		ErrorMessageExcerpt: errorExcerpt(err),
		ErrorBodyHash:       errorBodyHash(result.ErrorBody),
		StreamDeliveryTrace: result.StreamDeliveryTrace,
	}
	if attempt.Claim != nil {
		tokenID := attempt.Claim.TokenID()
		item.TokenID = &tokenID
		telemetry := attempt.Claim.Telemetry
		if telemetry.OwnerUserID > 0 {
			item.TokenOwnerUserID = &telemetry.OwnerUserID
		}
		item.ClaimID = int64PtrFromUint64(telemetry.ClaimID)
		item.CandidateCount = ptrInt(telemetry.CandidateCount)
		item.ReadyTokens = ptrInt(telemetry.SnapshotReadyTokens)
		if telemetry.SnapshotVersion > 0 {
			item.SnapshotVersion = &telemetry.SnapshotVersion
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return p.insertGatewayAttempt(item)
}

func (p *Pipeline) insertGatewayAttempt(item store.GatewayRequestAttempt) *int64 {
	if p == nil || p.store == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id, err := p.store.InsertGatewayRequestAttempt(ctx, item)
	if err != nil {
		if p.logger != nil {
			p.logger.Warn("gateway attempt log write failed", "request_id", item.RequestID, "attempt", item.AttemptIndex, "error", err)
		}
		return nil
	}
	return &id
}

func (p *Pipeline) tokenStateEventContext(requestID string, intent RequestIntent, status int, outcome Outcome, attemptID *int64, claims ...*tokens.Claim) store.TokenStateEventContext {
	var fence *store.QuotaRecoveryCredentialFence
	if len(claims) > 0 && claims[0] != nil && claims[0].Token != nil {
		t := claims[0].Token.Token
		id := ""
		if t.AccountID != nil {
			id = *t.AccountID
		}
		fence = &store.QuotaRecoveryCredentialFence{AccessToken: t.AccessToken, RefreshToken: t.RefreshToken, AccountID: id}
	}
	return store.TokenStateEventContext{
		CredentialFence:         fence,
		RequestID:               requestID,
		GatewayRequestAttemptID: attemptID,
		Endpoint:                intent.Endpoint,
		Model:                   intent.Model,
		StatusCode:              ptrInt(status),
		SelectionMode:           strings.TrimSpace(intent.SelectionMode),
		CallerOwnerUserID:       ptrPositiveInt64(intent.CallerOwnerUserID),
		Metadata: map[string]any{
			"outcome":               string(outcome),
			"exclude_owner_user_id": intent.ExcludeOwnerUserID,
			"target_token_id":       intent.TargetTokenID,
		},
	}
}

func (p *Pipeline) commitTokenError(tokenID int64, tokenOwnerUserID *int64, message string, deactivate bool, cooldownUntil *time.Time, eventCtx store.TokenStateEventContext) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := p.withCommitRetry(ctx, func(ctx context.Context) error {
			return p.store.MarkTokenErrorWithContext(ctx, tokenID, message, deactivate, cooldownUntil, eventCtx)
		}); err != nil {
			p.commitFailures.Add(1)
			if p.logger != nil {
				p.logger.Error("mark token error failed", "token_id", tokenID, "error", err)
			}
			return
		}
		if deactivate && p.tokens != nil {
			if err := p.tokens.Refresh(ctx); err != nil && p.logger != nil {
				p.logger.Warn("token snapshot refresh after deactivate failed", "token_id", tokenID, "error", err)
			}
			if tokenOwnerUserID != nil {
				if err := p.tokens.RefreshOwner(ctx, *tokenOwnerUserID); err != nil && p.logger != nil {
					p.logger.Warn("owner token snapshot refresh after deactivate failed", "token_id", tokenID, "owner_user_id", *tokenOwnerUserID, "error", err)
				}
			}
		}
	}()
}

func boolPtr(value bool) *bool {
	return &value
}

func int64PtrFromUint64(value uint64) *int64 {
	if value == 0 || value > uint64(^uint64(0)>>1) {
		return nil
	}
	out := int64(value)
	return &out
}

func errorExcerpt(err error) *string {
	if err == nil {
		return nil
	}
	text := strings.TrimSpace(err.Error())
	if text == "" {
		return nil
	}
	if len(text) > 512 {
		text = text[:512]
	}
	return &text
}

func errorBodyHash(raw []byte) *string {
	if len(raw) == 0 {
		return nil
	}
	sum := sha256.Sum256(raw)
	value := hex.EncodeToString(sum[:])
	return &value
}

func attemptErrorCode(status int, raw []byte, err error, outcome Outcome) *string {
	if status >= 200 && status < 400 && err == nil {
		return nil
	}
	if code := errorCodeFromBody(raw); code != "" {
		return &code
	}
	if outcome != "" && outcome != OutcomeSuccess {
		value := string(outcome)
		return &value
	}
	return nil
}

func errorCodeFromBody(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return ""
	}
	if nested, ok := payload["error"].(map[string]any); ok {
		if code := errorCodeFromMap(nested); code != "" {
			return code
		}
	}
	if response, ok := payload["response"].(map[string]any); ok {
		if nested, ok := response["error"].(map[string]any); ok {
			if code := errorCodeFromMap(nested); code != "" {
				return code
			}
		}
	}
	return errorCodeFromMap(payload)
}

func errorCodeFromMap(payload map[string]any) string {
	for _, key := range []string{"code", "type", "error_code"} {
		if value, ok := payload[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func (p *Pipeline) withCommitRetry(ctx context.Context, fn func(context.Context) error) error {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := fn(ctx); err != nil {
			lastErr = err
			timer := time.NewTimer(time.Duration(attempt+1) * 100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}
		return nil
	}
	return lastErr
}

func (p *Pipeline) finalLog(ctx context.Context, requestID string, intent RequestIntent, started time.Time, status int, success bool, attempts int, tokenID *int64, tokenOwnerUserID *int64, accountID *string, errMsg *string, timing map[string]any, promptCacheContext *PromptCacheContext, upstreamSessionIDHash *string, upstreamSessionIDSource *string, affinityResult tokens.PromptAffinityResult, usage *UsageMetrics, upstreamResponseID string, firstTokenAt *time.Time, downstreamConnectionID string, streamDeliveryTrace *store.StreamDeliveryTrace) {
	finished := time.Now().UTC()
	duration := int(finished.Sub(started).Milliseconds())
	if timing == nil {
		timing = map[string]any{}
	}
	timing["total_ms"] = duration
	trace := updatePromptTrace(promptCacheContext, affinityResult, usage, upstreamResponseID, status)
	p.logs.Submit(ctx, store.RequestLog{
		RequestID:                     requestID,
		OwnerUserID:                   ptrInt64(intent.OwnerUserID),
		APIKeyID:                      intent.APIKeyID,
		TokenOwnerUserID:              tokenOwnerUserID,
		SelectionMode:                 nullable(strings.TrimSpace(intent.SelectionMode)),
		CallerOwnerUserID:             ptrPositiveInt64(intent.CallerOwnerUserID),
		Endpoint:                      intent.Endpoint,
		Model:                         nullable(intent.Model),
		ModelName:                     nullable(intent.Model),
		IsStream:                      intent.Stream,
		StatusCode:                    ptrInt(status),
		Success:                       &success,
		AttemptCount:                  attempts,
		TokenID:                       tokenID,
		AccountID:                     accountID,
		StartedAt:                     started,
		FinishedAt:                    &finished,
		FirstTokenAt:                  firstTokenAt,
		TTFTMs:                        ttftMillis(started, firstTokenAt),
		DurationMs:                    &duration,
		TimingSpans:                   timing,
		StreamDeliveryState:           streamDeliveryState(streamDeliveryTrace),
		DownstreamConnectionID:        nullable(downstreamConnectionID),
		StreamDeliveryTrace:           streamDeliveryTrace,
		InputTokens:                   usageInt(usage, func(u *UsageMetrics) int { return u.InputTokens }),
		CacheWriteInputTokens:         usageInt(usage, func(u *UsageMetrics) int { return u.CacheWriteInputTokens }),
		CacheWriteTokensSource:        usageString(usage, func(u *UsageMetrics) string { return u.CacheWriteTokensSource }),
		CachedInputTokens:             usageInt(usage, func(u *UsageMetrics) int { return u.CachedInputTokens }),
		OutputTokens:                  usageInt(usage, func(u *UsageMetrics) int { return u.OutputTokens }),
		TotalTokens:                   usageInt(usage, func(u *UsageMetrics) int { return u.TotalTokens }),
		EstimatedCostUSD:              usageFloat(usage, func(u *UsageMetrics) *float64 { return u.EstimatedCostUSD }),
		RequestPayloadHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.RequestPayloadHash }),
		UpstreamPayloadHash:           promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.UpstreamPayloadHash }),
		PromptTemplateHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptTemplateHash }),
		PromptDynamicHash:             promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptDynamicHash }),
		PromptCacheSource:             promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.Source }),
		PromptCacheKeyHash:            promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheKeyHash }),
		PromptCacheRetentionRequested: promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheRetentionRequested }),
		PromptCacheRetentionSent:      promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PromptCacheRetentionSent }),
		SessionIDHash:                 firstNonNilString(upstreamSessionIDHash, promptString(promptCacheContext, func(c *PromptCacheContext) string { return shortHash(c.SessionID, 64) })),
		SessionIDSource:               firstNonNilString(upstreamSessionIDSource, promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.SessionIDSource })),
		PreviousResponseIDHash:        promptString(promptCacheContext, func(c *PromptCacheContext) string { return c.PreviousResponseIDHash }),
		UpstreamResponseID:            nullable(upstreamResponseID),
		CacheHitRatio:                 usageFloatValue(usage, func(u *UsageMetrics) *float64 { return u.CacheHitRatio }),
		CacheAffinityResult:           nullable(affinityResult.Result),
		CacheAffinityLaneIndex:        affinityResult.LaneIndex,
		PromptCacheTrace:              trace,
		ErrorMessage:                  errMsg,
	}, true)
}

func (p *Pipeline) recordPromptCacheSuccess(promptCacheContext *PromptCacheContext, claim *tokens.Claim, responseID string) {
	if promptCacheContext == nil {
		return
	}
	if responseID != "" {
		p.tokens.BindPromptResponseOwner(p.affinity, responseID, claim, p.cfg.PromptCache.ResponseTTL)
	}
}

func copyProxyHeaders(dst, src http.Header) {
	for key, values := range src {
		lower := strings.ToLower(key)
		if lower == "host" || lower == "authorization" || lower == "x-api-key" || lower == "proxy-authorization" || lower == "cookie" || lower == "chatgpt-account-id" || lower == "content-length" || lower == "content-encoding" || lower == "accept-encoding" || strings.HasPrefix(lower, "x-oaix-") {
			continue
		}
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for key, values := range src {
		lower := strings.ToLower(key)
		if lower == "content-length" || lower == "connection" || lower == "set-cookie" || lower == "set-cookie2" {
			continue
		}
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func copyAndFlush(w http.ResponseWriter, reader io.Reader, observer *usageObserver) (int64, error) {
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	var written int64
	for {
		n, readErr := reader.Read(buf)
		if n > 0 {
			if observer != nil {
				observer.Observe(buf[:n])
			}
			m, writeErr := w.Write(buf[:n])
			written += int64(m)
			if flusher != nil {
				flusher.Flush()
			}
			if writeErr != nil {
				return written, writeErr
			}
			if m != n {
				return written, io.ErrShortWrite
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return written, nil
			}
			return written, readErr
		}
	}
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	if status <= 0 {
		status = http.StatusBadGateway
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(openai.NewError(message, "gateway_error", "oaix_gateway_error"))
}

func writeErrorResponse(w http.ResponseWriter, stream bool, status int, message string) {
	if stream {
		writeSSEError(w, status, message)
		return
	}
	writeJSONError(w, status, message)
}

func writeFinalErrorResponse(w http.ResponseWriter, stream bool, downstreamStarted bool, status int, message string) {
	if stream && downstreamStarted {
		writeSSEErrorEvent(w, status, message)
		return
	}
	writeErrorResponse(w, stream, status, message)
}

func writeResponsesFailureResponse(w http.ResponseWriter, downstreamStarted bool, failure *responsesFailureTerminal, trace *store.StreamDeliveryTrace) error {
	if failure == nil {
		return errors.New("missing response.failed terminal")
	}
	if downstreamStarted {
		err := writeDownstreamStreamEvent(w, trace, failure.streamEvent(), true)
		finishDeliveredResponsesFailureTrace(trace, err, false, failure.sourceEventType)
		return err
	}
	status := failure.status
	if status <= 0 {
		status = http.StatusBadGateway
	}
	err := writeResponsesFailureJSON(w, status, failure.data)
	finishDeliveredResponsesFailureTrace(trace, err, true, failure.sourceEventType)
	return err
}

func writeResponsesFailureJSON(w http.ResponseWriter, status int, raw []byte) error {
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return err
	}
	response, ok := payload["response"].(map[string]any)
	if !ok {
		return errors.New("response.failed terminal is missing response")
	}
	errorObject, ok := response["error"].(map[string]any)
	if !ok {
		return errors.New("response.failed terminal is missing response.error")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(map[string]any{"error": errorObject})
}

func writeSSEError(w http.ResponseWriter, status int, message string) {
	if status <= 0 {
		status = http.StatusBadGateway
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(status)
	writeSSEErrorEvent(w, status, message)
}

func writeSSEErrorEvent(w http.ResponseWriter, status int, message string) {
	if status <= 0 {
		status = http.StatusBadGateway
	}
	payload, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "gateway_error",
			"code":    "oaix_gateway_error",
			"status":  status,
		},
	})
	_, _ = w.Write(sse.Encode("error", payload))
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func requestID(r *http.Request) string {
	for _, key := range []string{"X-Request-ID", "X-OAIX-Request-ID", "OpenAI-Request-ID"} {
		if value := strings.TrimSpace(r.Header.Get(key)); value != "" {
			return value
		}
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%s", time.Now().UnixNano(), r.RemoteAddr, r.URL.Path)))
	return "oaix-" + hex.EncodeToString(sum[:8])
}

func normalizeIntent(intent RequestIntent, body []byte) RequestIntent {
	return normalizeIntentDocument(intent, newRequestDocument(body, ""))
}

func normalizeIntentDocument(intent RequestIntent, document *RequestDocument) RequestIntent {
	payload, _ := document.Object()
	strictPayload, _ := document.StrictObject()
	switch intent.Endpoint {
	case "/v1/responses", "/v1/responses/compact", "/v1/chat/completions":
		// Read service_tier through the same map decoder used to prepare the
		// upstream payload. In particular, duplicate JSON keys must resolve the
		// same way here and upstream; otherwise an earlier value with the wrong
		// type can make struct decoding fail while a later Fast tier is still
		// forwarded, bypassing the Fast token allow-list.
		if payload != nil {
			serviceTier, _ := payload["service_tier"].(string)
			intent.ServiceTier = serviceTier
			intent.RequireFast = serviceTier == "priority" || serviceTier == "fast"
		}
	}
	switch intent.Endpoint {
	case "/v1/responses":
		if strictPayload != nil {
			if intent.Model == "" {
				intent.Model, _ = strictPayload["model"].(string)
			}
			if !intent.Stream {
				intent.Stream, _ = strictPayload["stream"].(bool)
			}
		}
	case "/v1/chat/completions":
		if strictPayload != nil {
			if intent.Model == "" {
				intent.Model, _ = strictPayload["model"].(string)
			}
			if !intent.Stream {
				intent.Stream, _ = strictPayload["stream"].(bool)
			}
		}
	case "/v1/images/generations":
		if strictPayload != nil && intent.Model == "" {
			intent.Model, _ = strictPayload["model"].(string)
		}
	case alphaSearchEndpoint:
		if strictPayload != nil && intent.Model == "" {
			if model, ok := strictPayload["model"].(string); ok {
				intent.Model = model
			}
		}
		intent.Stream = false
	default:
		if strictPayload != nil {
			if intent.Model == "" {
				if model, ok := strictPayload["model"].(string); ok {
					intent.Model = model
				}
			}
			if !intent.Stream {
				stream, _ := strictPayload["stream"].(bool)
				intent.Stream = stream
			}
		}
	}
	return intent
}

func clientIP(r *http.Request) string {
	for _, key := range []string{"X-Forwarded-For", "X-Real-IP"} {
		if value := strings.TrimSpace(r.Header.Get(key)); value != "" {
			if first, _, ok := strings.Cut(value, ","); ok {
				return strings.TrimSpace(first)
			}
			return value
		}
	}
	return r.RemoteAddr
}

func contentType(value string) string {
	if strings.TrimSpace(value) == "" {
		return "application/json"
	}
	return value
}

func isSSE(contentType string) bool {
	return strings.Contains(strings.ToLower(contentType), "text/event-stream")
}

func nullable(value string) *string {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return &value
}

func firstNonNilString(values ...*string) *string {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func ptrInt(value int) *int {
	return &value
}

func ptrInt64(value int64) *int64 {
	return &value
}

func ptrPositiveInt64(value int64) *int64 {
	if value <= 0 {
		return nil
	}
	return &value
}

func stringPtr(value string) *string {
	return &value
}
