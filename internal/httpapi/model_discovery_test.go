package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yym68686/oaix/internal/store"
	"github.com/yym68686/oaix/internal/tokens"
)

func TestCatalogAutoVersionAndDefaultDiscovery(t *testing.T) {
	const owner = 25
	app := modelsCatalogTestApp(t, owner, []store.Token{modelsCatalogToken(1, owner, "pro", "test", "test")})
	var version atomic.Value
	version.Store("1.200.1")
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("ChatGPT-Account-ID") != "" {
			t.Error("sent account data to registry")
		}
		fmt.Fprintf(w, `{"name":"@openai/codex","version":"%s"}`, version.Load())
	}))
	defer registry.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query().Get("client_version")
		if !strings.Contains(r.UserAgent(), "/"+v+" ") {
			t.Error("mismatched agent")
		}
		slug := "gpt-6-sol"
		if v == "1.200.1" {
			slug = "gpt-new-preview"
		}
		fmt.Fprintf(w, `{"models":[{"slug":"%s","service_tiers":[{"id":"priority"}]}]}`, slug)
	}))
	defer server.Close()
	app.modelCatalog.upstreamURL = server.URL
	intent := tokens.Intent{OwnerUserID: owner, Model: "gpt-new-preview", TargetTokenID: 1}
	eligible, err := app.tokens.ModelEligibleTokenIDs(context.Background(), intent, intent.Model, time.Now())
	if err != nil || len(eligible) != 0 {
		t.Fatalf("before version change: %v %v", eligible, err)
	}
	refresh := func() error { return app.updateCatalogVersion(context.Background(), registry.Client(), registry.URL) }
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	version.Store("1.199.9")
	if err := refresh(); err != nil || app.catalogVersion() != "1.200.1" {
		t.Fatal("version downgraded")
	}
	version.Store("1.201.0-beta.1")
	if err := refresh(); err == nil || app.catalogVersion() != "1.200.1" {
		t.Fatal("accepted prerelease")
	}
	eligible, err = app.tokens.ModelEligibleTokenIDs(context.Background(), intent, intent.Model, time.Now())
	if err != nil || len(eligible) != 1 {
		t.Fatalf("new model not ready: %v %v", eligible, err)
	}
	intent.RequireModelCapability = true
	intent.ModelEligibleTokens = eligible
	claim, err := app.tokens.Claim(context.Background(), intent)
	if err != nil {
		t.Fatal(err)
	}
	claim.Release()
	if got := serveModelsForOwner(app, owner); got.Header().Get("X-OAIX-Models-Client-Version") != "1.200.1" || !strings.Contains(got.Body.String(), intent.Model) {
		t.Fatal("legacy request lowered discovery version")
	}
	if normalizeConfiguredTokenProbeModel(intent.Model) != intent.Model {
		t.Fatal("probe rejected discovered model")
	}
}

func TestOpenAIModelListUsesEffectiveUnion(t *testing.T) {
	const owner = 89
	pro := modelsCatalogToken(1, owner, "pro", "pro", "pro")
	other := modelsCatalogToken(2, owner, "prolite", "other", "other")
	other.ModelAccessConfigured = true
	other.AllowedModels = []string{"gpt-6.2-sol"}
	disabled := modelsCatalogToken(3, owner, "team", "team", "team")
	disabled.ModelAccessConfigured = true
	app := modelsCatalogTestApp(t, owner, []store.Token{pro, other, disabled})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("ChatGPT-Account-Id") {
		case "pro":
			io.WriteString(w, `{"models":[{"slug":"gpt-6.3-astra"},{"slug":"hidden","visibility":"hide"},{"slug":"not-in-api","supported_in_api":false}]}`)
		case "other":
			io.WriteString(w, `{"models":[{"slug":"gpt-6.2-sol"},{"slug":"gpt-off"}]}`)
		case "team":
			io.WriteString(w, `{"models":[{"slug":"gpt-disabled"}]}`)
		}
	}))
	defer upstream.Close()
	app.modelCatalog.upstreamURL = upstream.URL
	id := int64(owner)
	request := withAuthContext(httptest.NewRequest("GET", "/v1/models", nil), &AuthContext{UserID: &id})
	response := httptest.NewRecorder()
	app.models(response, request)
	var payload openAIModelsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range payload.Data {
		ids = append(ids, m.ID)
	}
	if !slices.Equal(ids, []string{"gpt-6.2-sol", "gpt-6.3-astra", "gpt-image-2"}) {
		t.Errorf("list=%v", ids)
	}
}

func TestCatalogRefreshFromOrdinaryTraffic(t *testing.T) {
	const owner = 73
	app := modelsCatalogTestApp(t, owner, []store.Token{modelsCatalogToken(1, owner, "pro", "test", "test")})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			io.WriteString(w, `{"models":[{"slug":"old"}]}`)
		case 2:
			io.WriteString(w, `{"models":[{"slug":"new"}]}`)
		default:
			io.WriteString(w, `{"models":[{"slug":""}]}`)
		}
	}))
	defer server.Close()
	app.modelCatalog.upstreamURL = server.URL
	app.modelCatalog.cacheTTL = time.Millisecond
	lookup := func() int {
		got, _ := app.tokens.ModelEligibleTokenIDs(context.Background(), tokens.Intent{OwnerUserID: owner}, "new", time.Now())
		return len(got)
	}
	if lookup() != 0 {
		t.Fatal("unknown model matched")
	}
	time.Sleep(5 * time.Millisecond)
	if lookup() != 1 {
		t.Fatal("stale capability blocked the first request for a new model")
	}
	time.Sleep(5 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		lookup()
		time.Sleep(2 * time.Millisecond)
	}
	for i := 0; i < 10; i++ {
		if lookup() != 1 {
			t.Fatal("bad refresh evicted last good catalog")
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("refresh requests=%d", calls.Load())
	}
}

func TestFastModelJoinsPendingCatalogRefresh(t *testing.T) {
	const owner = 78
	app := modelsCatalogTestApp(t, owner, []store.Token{modelsCatalogToken(1, owner, "pro", "test", "test")})
	var calls atomic.Int32
	started := make(chan struct{})
	pending, release := context.WithCancel(context.Background())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			io.WriteString(w, `{"models":[{"slug":"regular"}]}`)
		case 2:
			close(started)
			<-pending.Done()
			io.WriteString(w, `{"models":[{"slug":"regular","service_tiers":[{"id":"priority"}]}]}`)
		default:
			t.Error("parallel lookups should share a single refresh")
		}
	}))
	defer server.Close()
	defer release()
	app.modelCatalog.upstreamURL = server.URL
	app.modelCatalog.cacheTTL = time.Nanosecond
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	intent := tokens.Intent{OwnerUserID: owner, Model: "regular"}
	for i := 0; i < 2; i++ {
		eligible, err := app.tokens.ModelEligibleTokenIDs(ctx, intent, intent.Model, time.Now())
		if err != nil || len(eligible) != 1 {
			t.Fatalf("known model blocked by refresh: %v %v", eligible, err)
		}
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("background refresh did not start")
	}
	intent.RequireFast = true
	// A second lookup must not return the stale non-Fast answer.
	time.AfterFunc(10*time.Millisecond, release)
	eligible, err := app.tokens.FastEligibleTokenIDs(ctx, intent, intent.Model, time.Now())
	if err != nil || len(eligible) != 1 || calls.Load() != 2 {
		t.Fatalf("Fast lookup did not join refresh: %v %v, calls=%d", eligible, err, calls.Load())
	}
}
