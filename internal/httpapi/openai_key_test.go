package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/yym68686/oaix/internal/importer"
	"github.com/yym68686/oaix/internal/store"
)

func TestOpenAIKeyImportFormats(t *testing.T) {
	for _, raw := range []string{
		"OPENAI_API_KEY=sk-proj-fixture----123",
		"sk-proj-fixture----123\nsk-proj-fixture----123",
		`[{"OPENAI_API_KEY":"sk-proj-fixture----123"},{"api_key":"sk-proj-fixture----123"}]`,
		`{"tokens":["sk-proj-fixture----123",{"token":"sk-proj-fixture----123"}]}`,
		`{"accounts":[{"platform":"openai","credentials":{"api_key":"sk-proj-fixture----123","base_url":"https://api.openai.com/v1"}}]}`,
		`{"access_token":"sk-proj-fixture----123","refresh_token":"rt-dont-use","email":"other@example.test","account_id":"abc","share_enabled":true}`,
	} {
		items, err := parseImportTextPayloads(raw)
		if err != nil {
			t.Fatal(err)
		}
		items, summary := finalizeImportParse(items, importTextInputCount(raw, items))
		if len(items) != 1 || summary.RejectedCount != 0 {
			t.Fatalf("parse: %+v", summary)
		}
		item := items[0]
		if item["access_token"] != "sk-proj-fixture----123" || item["auth_mode"] != "openai_api_key" ||
			item["refresh_token"] != nil || item["email"] != nil || item["share_enabled"] != nil || item["account_id"] != nil {
			t.Fatal("unexpected OpenAI key normalization")
		}
	}
	if _, err := parseImportTextPayloads(`{"api_key":"sk-proj-fixture"`); err == nil {
		t.Fatal("malformed key JSON fell through to OAuth")
	}
	raw := `["sk-proj-...","sk-admin-unsafe","sk-ant-fake",{"api_key":"sk-x","base_url":"https://other.invalid"},"rt-valid","sk-svcacct-fixture"]`
	items, err := parseImportTextPayloads(raw)
	if err != nil {
		t.Fatal(err)
	}
	items, summary := finalizeImportParse(items, importTextInputCount(raw, items))
	if len(items) != 2 || summary.RejectedCount != 4 || items[0]["refresh_token"] != "rt-valid" || items[1]["access_token"] != "sk-svcacct-fixture" {
		t.Fatalf("unexpected mixed parse: %+v", summary)
	}
}

func TestOpenAIKeyProbeAndQuota(t *testing.T) {
	token := store.Token{ID: 9, IsActive: true, AccessToken: "sk-proj-fixture-abc"}
	if quotaEligible(token) || quotaActionEligible(token) || token.HasRefreshableOAuthToken() || tokenProbeCredentialMode(token) != "openai_api_key" {
		t.Fatal("API key treated as OAuth")
	}
	app := &App{}
	app.SetProbeRequestDoer(probeDoerFunc(func(ctx context.Context, req *http.Request) (*http.Response, error) {
		if req.URL.String() != "https://api.openai.com/v1/responses" || req.Header.Get("Authorization") != "Bearer "+token.AccessToken || req.Header.Get("Originator") != "" || req.Header.Get("Session_id") != "" {
			t.Fatal("wrong probe destination or headers")
		}
		return &http.Response{StatusCode: 401, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"invalid sk-proj-fixture-abc or sk-proj-***abc","code":"invalid_api_key"}}`))}, nil
	}))
	result, _ := app.executeTokenProbeWithAuth(t.Context(), token, "gpt-5")
	if result.Outcome != tokenProbeDisabled || strings.Contains(result.RawResponse+result.Detail, "sk-") {
		t.Fatalf("unexpected result: %v %s", result.Outcome, result.ErrorCode)
	}
}

func TestOpenAIKeyImportJobWithDatabase(t *testing.T) {
	h := newMultiUserHarness(t)
	user, login := h.createUser(t, "official")
	key := fmt.Sprintf("sk-proj-fixture-%d", time.Now().UnixNano())
	parsed := expectStatus(t, h.request(t, http.MethodPost, "/api/import/parse", login.PlaintextKey, `{"text":"`+key+`"}`), http.StatusOK)
	raw, _ := json.Marshal(map[string]any{"tokens": parsed["items"], "import_queue_position": "back"})
	job := expectStatus(t, h.request(t, http.MethodPost, "/api/import/jobs", login.PlaintextKey, string(raw)), http.StatusAccepted)
	id := int64(job["job"].(map[string]any)["id"].(float64))
	items, err := h.db.ListImportJobItems(t.Context(), id)
	if err != nil || len(items) != 1 {
		t.Fatalf("queued items=%d err=%v", len(items), err)
	}
	v, err := (importer.TokenPayloadValidator{}).Validate(t.Context(), items[0])
	if err != nil || v.AccessToken != key || v.RefreshToken != "" {
		t.Fatalf("unexpected worker result: %v", err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		result, err := h.db.PublishImportPayloads(t.Context(), id, []map[string]any{v.Payload}, "test")
		if err != nil || len(result.Tokens) != 1 || result.Created != 1-attempt || result.Updated != attempt {
			t.Fatalf("publish %d failed: %v", attempt, err)
		}
		token, err := h.db.GetToken(t.Context(), result.Tokens[0].ID)
		if err != nil || token.OwnerUserID != user.ID || token.ShareEnabled || !token.IsOpenAIKey() || !token.IsAccessTokenOnly() || token.HasRefreshableOAuthToken() || !strings.HasPrefix(token.RefreshToken, "access:") {
			t.Fatalf("stored key metadata incorrect: %v", err)
		}
	}
	list := expectStatus(t, h.request(t, http.MethodGet, "/api/tokens?include_quota=true", login.PlaintextKey, ""), http.StatusOK)
	encoded, _ := json.Marshal(list)
	if bytes.Contains(encoded, []byte(key)) || !bytes.Contains(encoded, []byte(`"credential_mode":"openai_api_key"`)) {
		t.Fatal("unexpected key list presentation")
	}
}
