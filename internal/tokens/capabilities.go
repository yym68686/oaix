package tokens

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"
)

const unknownPlanKey = "unknown"

type CapabilityResolver func(ctx context.Context, ownerUserID int64, waitForRefresh bool) error

type planCapabilityKey struct {
	ownerUserID int64
	plan        string
}

type planModelCapability struct {
	clientVersion string
	models        map[string]struct{}
	catalogKnown  bool
	fastModels    map[string]struct{}
	hidden        map[string]bool
	refreshAfter  time.Time
	validUntil    time.Time
}

// PlanCatalog belongs to one subscription plan within one owner's pool.
// Hidden tools can still be addressed by Codex without appearing in model pickers.
type PlanCatalog struct {
	ClientVersion                    string
	Models, FastModels, HiddenModels []string
	RefreshAfter, ValidUntil         time.Time
}

func (m *Manager) SetPlanModelCapabilities(ownerUserID int64, plan, clientVersion string, fastModels []string, validUntil time.Time) {
	m.setPlanModelCatalog(ownerUserID, plan, PlanCatalog{ClientVersion: clientVersion, FastModels: fastModels, ValidUntil: validUntil}, false)
}

func (m *Manager) SetPlanModelCatalog(ownerUserID int64, plan, clientVersion string, availableModels, fastModels []string, validUntil time.Time) {
	m.PublishPlanCatalog(ownerUserID, plan, PlanCatalog{ClientVersion: clientVersion, Models: availableModels, FastModels: fastModels, ValidUntil: validUntil})
}

func (m *Manager) PublishPlanCatalog(ownerUserID int64, plan string, catalog PlanCatalog) {
	m.setPlanModelCatalog(ownerUserID, plan, catalog, true)
}

func (m *Manager) setPlanModelCatalog(ownerUserID int64, plan string, catalog PlanCatalog, catalogKnown bool) {
	if m == nil || ownerUserID <= 0 {
		return
	}
	key := planCapabilityKey{
		ownerUserID: ownerUserID,
		plan:        normalizePlanKey(plan),
	}
	models := make(map[string]struct{}, len(catalog.Models))
	for _, model := range catalog.Models {
		if normalized := normalizeModelKey(model); normalized != "" {
			models[normalized] = struct{}{}
		}
	}
	fast := make(map[string]struct{}, len(catalog.FastModels))
	for _, model := range catalog.FastModels {
		if normalized := normalizeModelKey(model); normalized != "" {
			fast[normalized] = struct{}{}
		}
	}
	hidden := make(map[string]bool, len(catalog.HiddenModels))
	for _, model := range catalog.HiddenModels {
		hidden[normalizeModelKey(model)] = true
	}
	m.capabilityMu.Lock()
	now := time.Now().UTC()
	if m.capabilityWrites.Add(1)%128 == 0 {
		for existingKey, capability := range m.capabilities {
			if capabilityExpired(capability, now) {
				delete(m.capabilities, existingKey)
			}
		}
	}
	if existing, ok := m.capabilities[key]; ok && !capabilityExpired(existing, now) && CompareClientVersions(catalog.ClientVersion, existing.clientVersion) < 0 {
		m.capabilityMu.Unlock()
		return
	}
	m.capabilities[key] = planModelCapability{
		clientVersion: strings.TrimSpace(catalog.ClientVersion),
		models:        models,
		catalogKnown:  catalogKnown,
		fastModels:    fast,
		refreshAfter:  catalog.RefreshAfter,
		validUntil:    catalog.ValidUntil,
		hidden:        hidden,
	}
	m.capabilityMu.Unlock()
}

func (m *Manager) ModelsForOwnerPlan(ownerUserID int64, plan, clientVersion string, now time.Time) ([]string, bool) {
	if m == nil || ownerUserID <= 0 {
		return nil, false
	}
	key := planCapabilityKey{ownerUserID: ownerUserID, plan: normalizePlanKey(plan)}
	m.capabilityMu.RLock()
	capability, ok := m.capabilities[key]
	m.capabilityMu.RUnlock()
	if !ok || !capability.catalogKnown || capabilityExpired(capability, now) || strings.TrimSpace(clientVersion) != "" && capability.clientVersion != strings.TrimSpace(clientVersion) {
		return nil, false
	}
	models := make([]string, 0, len(capability.models))
	for model := range capability.models {
		if !capability.hidden[model] {
			models = append(models, model)
		}
	}
	sort.Strings(models)
	return models, true
}

// ModelEligibleTokenIDs uses a successfully fetched official per-plan catalog
// as a hard capability boundary. Plans without a current catalog remain
// eligible so a catalog outage cannot take otherwise healthy traffic offline.
func (m *Manager) ModelEligibleTokenIDs(ctx context.Context, intent Intent, model string, now time.Time) (map[int64]struct{}, error) {
	eligible := make(map[int64]struct{})
	if m == nil || normalizeModelKey(model) == "" || normalizeModelKey(model) == "gpt-image-2" {
		return eligible, nil
	}
	snapshot, _, err := m.snapshotForClaim(ctx, intent)
	if err != nil {
		return eligible, err
	}
	resolveErr := m.refreshCapabilities(ctx, snapshot, intent, model, now, false)
	m.capabilityMu.RLock()
	defer m.capabilityMu.RUnlock()
	for _, token := range snapshot.Ready {
		if token == nil {
			continue
		}
		capability, ok := m.capabilities[planCapabilityKey{ownerUserID: token.Token.OwnerUserID, plan: planKeyForToken(token)}]
		if token.Token.IsOpenAIKey() || !ok || !capability.catalogKnown || capabilityExpired(capability, now) || fastModelSetMatches(capability.models, model) {
			eligible[token.Token.ID] = struct{}{}
		}
	}
	return eligible, resolveErr
}

// RefreshModelCatalogsOnNextUse keeps the last good capabilities usable until
// a request for that owner can discover the new version's catalog.
func (m *Manager) RefreshModelCatalogsOnNextUse() {
	if m == nil {
		return
	}
	m.capabilityMu.Lock()
	defer m.capabilityMu.Unlock()
	for key, capability := range m.capabilities {
		capability.refreshAfter = time.Now()
		m.capabilities[key] = capability
	}
}

// A plan's refresh deadline is independent of the longer outage grace period.
// Check all ready plans so an existing subscription cannot hide a newly added one.
func (m *Manager) refreshCapabilities(ctx context.Context, snapshot *Snapshot, intent Intent, model string, now time.Time, fast bool) error {
	if intent.OwnerUserID <= 0 || isMarketplaceSelection(intent.SelectionMode) {
		return nil
	}
	m.capabilityMu.RLock()
	resolver := m.catalogResolver
	due := false
	for _, token := range snapshot.Ready {
		if token == nil || token.Token.IsOpenAIKey() {
			continue
		}
		capability, ok := m.capabilities[planCapabilityKey{ownerUserID: token.Token.OwnerUserID, plan: planKeyForToken(token)}]
		if !ok || (!fast && !capability.catalogKnown) || capabilityExpired(capability, now) ||
			(!capability.refreshAfter.IsZero() && !now.Before(capability.refreshAfter)) {
			due = true
			break
		}
	}
	if !due || resolver == nil {
		m.capabilityMu.RUnlock()
		return nil
	}
	// Keep known models on the fast path. When the stale catalog would
	// reject the request, join the refresh before deciding eligibility.
	waitForRefresh := true
	policy := Intent{OwnerUserID: intent.OwnerUserID, TargetTokenID: intent.TargetTokenID, RequiredPlan: intent.RequiredPlan, Model: model}
	for _, token := range snapshot.Ready {
		if !tokenMatchesIntent(token, policy) || token.Token.IsOpenAIKey() {
			continue
		}
		capability, ok := m.capabilities[planCapabilityKey{ownerUserID: token.Token.OwnerUserID, plan: planKeyForToken(token)}]
		if !ok || capabilityExpired(capability, now) {
			continue
		}
		models := capability.models
		if fast {
			models = capability.fastModels
		}
		if fastModelSetMatches(models, model) {
			waitForRefresh = false
			break
		}
	}
	m.capabilityMu.RUnlock()
	return resolver(ctx, intent.OwnerUserID, waitForRefresh)
}

// SetCapabilityResolver installs the on-demand probe for normal and Fast requests.
func (m *Manager) SetCapabilityResolver(resolver CapabilityResolver) {
	if m == nil {
		return
	}
	m.capabilityMu.Lock()
	m.catalogResolver = resolver
	m.capabilityMu.Unlock()
}

// AvailablePlansForOwner returns the owner's ready ChatGPT plans for Codex catalog requests.
func (m *Manager) AvailablePlansForOwner(ownerUserID int64) []string {
	if m == nil || ownerUserID <= 0 {
		return nil
	}
	snapshot := m.SnapshotForOwner(ownerUserID)
	seen := make(map[string]struct{})
	for _, token := range snapshot.Ready {
		if token == nil || token.Token.IsOpenAIKey() {
			continue
		}
		seen[planKeyForToken(token)] = struct{}{}
	}
	plans := make([]string, 0, len(seen))
	for plan := range seen {
		plans = append(plans, plan)
	}
	sort.Strings(plans)
	return plans
}

// FastEligibleTokenIDs returns the hard allow-list for a Fast request. Unknown,
// expired, and explicitly non-Fast plan catalogs are all excluded.
func (m *Manager) FastEligibleTokenIDs(ctx context.Context, intent Intent, model string, now time.Time) (map[int64]struct{}, error) {
	eligible := make(map[int64]struct{})
	if m == nil || normalizeModelKey(model) == "" {
		return eligible, nil
	}
	snapshot, _, err := m.snapshotForClaim(ctx, intent)
	if err != nil {
		return eligible, err
	}
	resolveErr := m.refreshCapabilities(ctx, snapshot, intent, model, now, true)
	m.capabilityMu.RLock()
	defer m.capabilityMu.RUnlock()
	for _, token := range snapshot.Ready {
		if token != nil && m.tokenSupportsFastLocked(token, model, now) {
			eligible[token.Token.ID] = struct{}{}
		}
	}
	return eligible, resolveErr
}

// FastModelsForOwner returns the union of Fast-capable models for plans that
// still have at least one ready token in the owner's pool.
func (m *Manager) FastModelsForOwner(ownerUserID int64, clientVersion string, now time.Time) map[string]struct{} {
	models := make(map[string]struct{})
	if m == nil || ownerUserID <= 0 {
		return models
	}
	snapshot := m.SnapshotForOwner(ownerUserID)
	readyPlans := make(map[string]struct{})
	for _, token := range snapshot.Ready {
		if token != nil {
			readyPlans[planKeyForToken(token)] = struct{}{}
		}
	}
	m.capabilityMu.RLock()
	defer m.capabilityMu.RUnlock()
	clientVersion = strings.TrimSpace(clientVersion)
	for key, capability := range m.capabilities {
		if key.ownerUserID != ownerUserID {
			continue
		}
		if clientVersion != "" && capability.clientVersion != clientVersion {
			continue
		}
		if _, ok := readyPlans[key.plan]; !ok || capabilityExpired(capability, now) {
			continue
		}
		for model := range capability.fastModels {
			models[model] = struct{}{}
		}
	}
	return models
}

func (m *Manager) tokenSupportsFastLocked(token *RuntimeToken, model string, now time.Time) bool {
	capability, ok := m.capabilities[planCapabilityKey{
		ownerUserID: token.Token.OwnerUserID,
		plan:        planKeyForToken(token),
	}]
	return ok && !capabilityExpired(capability, now) && fastModelSetMatches(capability.fastModels, model)
}

func capabilityExpired(capability planModelCapability, now time.Time) bool {
	return !capability.validUntil.IsZero() && !now.Before(capability.validUntil)
}

func fastModelSetMatches(models map[string]struct{}, requested string) bool {
	requested = normalizeModelKey(requested)
	for model := range models {
		if requested == model || strings.HasPrefix(requested, model+"-") {
			return true
		}
	}
	return false
}

func planKeyForToken(token *RuntimeToken) string {
	if token == nil || token.Token.PlanType == nil {
		return unknownPlanKey
	}
	return normalizePlanKey(*token.Token.PlanType)
}

func normalizePlanKey(plan string) string {
	plan = strings.ToLower(strings.TrimSpace(plan))
	plan = strings.TrimPrefix(plan, "chatgpt_")
	if plan == "" {
		return unknownPlanKey
	}
	return plan
}

func normalizeModelKey(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}

func CompareClientVersions(left, right string) int {
	leftParts, leftOK := numericVersionParts(left)
	rightParts, rightOK := numericVersionParts(right)
	if leftOK != rightOK {
		if leftOK {
			return 1
		}
		return -1
	}
	if leftOK && rightOK {
		length := len(leftParts)
		if len(rightParts) > length {
			length = len(rightParts)
		}
		for index := 0; index < length; index++ {
			var leftPart, rightPart int64
			if index < len(leftParts) {
				leftPart = leftParts[index]
			}
			if index < len(rightParts) {
				rightPart = rightParts[index]
			}
			if leftPart < rightPart {
				return -1
			}
			if leftPart > rightPart {
				return 1
			}
		}
		return 0
	}
	return strings.Compare(strings.TrimSpace(left), strings.TrimSpace(right))
}

func numericVersionParts(version string) ([]int64, bool) {
	version = strings.TrimSpace(strings.TrimPrefix(version, "v"))
	if version == "" {
		return nil, false
	}
	parts := strings.Split(version, ".")
	result := make([]int64, 0, len(parts))
	for _, part := range parts {
		value, err := strconv.ParseInt(part, 10, 64)
		if err != nil || value < 0 {
			return nil, false
		}
		result = append(result, value)
	}
	return result, true
}
