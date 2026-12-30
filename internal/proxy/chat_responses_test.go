package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yym68686/oaix/internal/config"
	"github.com/yym68686/oaix/internal/store"
	"github.com/yym68686/oaix/internal/tokens"
	"github.com/yym68686/oaix/internal/transport"
)

func TestCodexChatBridge(t *testing.T) {
	const started = `{"type":"response.created","response":{"id":"resp_test","model":"next","created_at":100}}`
	const delta = `{"type":"response.output_text.delta","delta":" hi "}`
	const completed = `{"type":"response.completed","response":{"id":"resp_test","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":" hi "}]}],"usage":{"input_tokens":3,"input_tokens_details":{"cached_tokens":2},"output_tokens":2,"total_tokens":5}}}`
	const tool = `{"type":"response.output_item.done","output_index":1,"item":{"type":"function_call","name":"weather","call_id":"call_1","arguments":"{}"}}`
	const endTool = `{"type":"response.completed","response":{"id":"resp_test","output":[]}}`
	const failed = `{"type":"response.failed","response":{"error":{"code":"invalid_request","message":"bad input"}}}`
	for _, tc := range []struct {
		name      string
		stream    bool
		events    []string
		status    int
		committed bool
		want      string
	}{
		{"json", false, []string{started, delta, completed}, 200, true, `"prompt_tokens":3`},
		{"stream", true, []string{started, delta, completed}, 200, true, `"completion_tokens":2`},
		{"tool", false, []string{started, tool, endTool}, 200, true, `"finish_reason":"tool_calls"`},
		{"stream_tool", true, []string{started, tool, endTool}, 200, true, `"id":"call_1"`},
		{"preflight", true, []string{started, failed}, 400, false, ""},
		{"failure", true, []string{started, delta, failed}, 400, true, "bad input"},
		{"truncated", false, []string{started, delta}, 502, false, ""},
		{"stream_truncated", true, []string{started, delta}, 502, true, "without terminal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/backend-api/codex/responses" || r.Header.Get("Accept") != "text/event-stream" {
					t.Errorf("unexpected target %s", r.URL.Path)
				}
				var in map[string]any
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
					t.Error(err)
				}
				if in["stream"] != true || in["store"] != false || in["messages"] != nil || len(listValue(in["input"])) != 5 || in["model"] != "next" || in["service_tier"] != "priority" {
					t.Errorf("unexpected input %#v", in)
				}
				data, _ := json.Marshal(in)
				for _, part := range []string{`"type":"function_call_output"`, `"role":"developer"`, `"type":"input_image"`, `"type":"function_call"`, `"effort":"high"`, `"type":"function"`} {
					if !strings.Contains(string(data), part) {
						t.Errorf("missing %s in %s", part, data)
					}
				}
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range tc.events {
					fmt.Fprintf(w, "data: %s\n\n", event)
				}
			}))
			defer upstream.Close()
			cfg := config.Config{Upstream: config.UpstreamConfig{ResponsesURL: upstream.URL + "/backend-api/codex/responses", NonStreamMaxResponseBytes: 1 << 20}}
			client := transport.New(cfg.Upstream)
			defer client.CloseIdleConnections()
			p := &Pipeline{cfg: cfg, transport: client}
			body := []byte(`{"model":"next","stream_options":{"include_usage":true},"messages":[{"role":"system","content":"system prompt"},{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:example"}}]},{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"weather","arguments":"{}"}}]},{"role":"tool","tool_call_id":"x","content":"sun"},{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"weather"}}],"reasoning_effort":"high","service_tier":"fast"}`)
			attempt := Attempt{Claim: &tokens.Claim{Token: &tokens.RuntimeToken{Token: store.Token{ID: 1, AccessToken: "test"}}}, Body: body, Document: newRequestDocument(body, ""), Intent: RequestIntent{Endpoint: "/v1/chat/completions", Model: "next", Stream: tc.stream, RequireFast: true}}
			rec := httptest.NewRecorder()
			result, err := p.doAttempt(rec, httptest.NewRequest(http.MethodPost, attempt.Intent.Endpoint, nil), attempt)
			if (err != nil) != (tc.status >= 400) || result.Status != tc.status || result.Committed != tc.committed || (result.Committed && result.Retry) {
				t.Fatalf("unexpected result %+v %v", result, err)
			}
			original, _ := attempt.Document.Bytes()
			if string(original) != string(body) {
				t.Fatal("original request changed")
			}
			output := rec.Body.String()
			if !strings.Contains(output, tc.want) || strings.Contains(output, "response.completed") || strings.Contains(output, "[DONE]") != (tc.stream && tc.status == 200) {
				t.Fatalf("output: %s", output)
			}
			if tc.status == 200 && tc.events[len(tc.events)-1] == completed {
				if strings.Count(output, " hi ") != 1 || result.Usage == nil || result.Usage.CachedInputTokens != 2 || result.Usage.TotalTokens != 5 || result.ResponseID != "resp_test" {
					t.Fatalf("result %+v, output %s", result, output)
				}
			}
			if !tc.committed && rec.Body.Len() != 0 {
				t.Fatal("unexpected commit")
			}
		})
	}
}

func TestChatBridgeRespectsExplicitUpstream(t *testing.T) {
	p := &Pipeline{}
	p.cfg.Upstream.ResponsesURL = "https://example.test/backend-api/codex/responses"
	p.cfg.Upstream.ChatCompletionsURL = "https://example.test/v1/chat/completions"
	if p.chatViaResponses(RequestIntent{Endpoint: "/v1/chat/completions"}) {
		t.Fatal("explicit chat URL must win")
	}
}
