package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yym68686/oaix/internal/store"
	"github.com/yym68686/oaix/internal/transport"
)

type openAIStub struct {
	*transport.Client
	send func(*http.Request) *http.Response
}

func (s openAIStub) DoWithOptions(_ context.Context, r *http.Request, _ transport.RequestOptions) (*http.Response, error) {
	return s.send(r), nil
}

func TestOpenAIKeyNativeRequests(t *testing.T) {
	const key = "sk-proj-fixture-1"
	for _, tc := range []struct{ path, body, response, kind string }{
		{"/v1/responses", `{"model":"gpt-5","input":"hello","max_output_tokens":100,"previous_response_id":"resp_a","store":true,"stream":false}`, `{"id":"resp_x","output":[]}`, "application/json"},
		{"/v1/responses", `{"model":"gpt-5","input":"hello","stream":true}`, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_x\",\"status\":\"completed\",\"output\":[]}}\n\n", "text/event-stream"},
		{"/v1/chat/completions", `{"model":"gpt-5","messages":[]}`, `{"id":"chatcmpl-1","choices":[]}`, "application/json"},
		{"/v1/images/generations", `{"model":"gpt-image-2","prompt":"a cat"}`, `{"data":[{"b64_json":"fixture"}]}`, "application/json"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			fakes := &fakeProxyStore{tokens: []store.Token{{ID: 1, OwnerUserID: 8, IsActive: true, AccessToken: key}}}
			p := newProxyPipelineTestHarness(t, "https://codex.invalid/responses", 1, fakes)
			count := 0
			p.transport = openAIStub{send: func(r *http.Request) *http.Response {
				count++
				if r.URL.String() != "https://api.openai.com"+tc.path || r.Header.Get("Authorization") != "Bearer "+key {
					t.Fatal("unexpected API route or authorization")
				}
				data, _ := io.ReadAll(r.Body)
				if string(data) != tc.body {
					t.Fatalf("unexpected body %s", data)
				}
				for _, k := range []string{"Session_id", "ChatGPT-Account-ID", "Originator", "X-Api-Key", "Cookie", "OpenAI-Project", "X-OAIX-Foo"} {
					if r.Header.Get(k) != "" {
						t.Fatalf("unexpected header %s", k)
					}
				}
				return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Type": {tc.kind}}, Body: io.NopCloser(strings.NewReader(tc.response))}
			}}
			req := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
			for _, k := range []string{"Session_id", "ChatGPT-Account-ID", "Originator", "X-Api-Key", "Cookie", "OpenAI-Project", "X-OAIX-Foo", "Authorization"} {
				req.Header.Set(k, "downstream")
			}
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			p.Proxy(w, req, RequestIntent{Endpoint: tc.path})
			if count != 1 || w.Code != 200 || !strings.Contains(w.Body.String(), strings.TrimSpace(tc.response)) {
				t.Fatalf("calls=%d status=%d body=%s", count, w.Code, w.Body.String())
			}
		})
	}
}

func TestOpenAIKeyAfterCodexRetry(t *testing.T) {
	fakes := &fakeProxyStore{tokens: []store.Token{{ID: 1, OwnerUserID: 8, IsActive: true, AccessToken: "sk-proj-fixture-1"}, {ID: 2, OwnerUserID: 8, IsActive: true, AccessToken: "codex-fixture"}}}
	p := newProxyPipelineTestHarness(t, "https://codex.invalid/responses", 2, fakes)
	const body = `{"model":"gpt-5","input":"hello","store":true,"max_output_tokens":256}`
	var hosts []string
	p.transport = openAIStub{send: func(r *http.Request) *http.Response {
		hosts = append(hosts, r.URL.Host)
		if r.URL.Host == "codex.invalid" {
			return &http.Response{Request: r, StatusCode: 503, Body: io.NopCloser(strings.NewReader("temporarily unavailable"))}
		}
		data, _ := io.ReadAll(r.Body)
		if string(data) != body {
			t.Fatal("Codex changes carried over to API request")
		}
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"resp_ok"}`))}
	}}
	w := httptest.NewRecorder()
	p.Proxy(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)), RequestIntent{Endpoint: "/v1/responses"})
	if strings.Join(hosts, ",") != "codex.invalid,api.openai.com" || w.Code != 200 {
		t.Fatalf("attempts=%v result=%d", hosts, w.Code)
	}
}

func TestOpenAIKeyRestrictedEndpoints(t *testing.T) {
	if _, err := openAIURL(RequestIntent{Endpoint: alphaSearchEndpoint}); err == nil {
		t.Fatal("alpha search allowed")
	}
	token := store.Token{ID: 1, OwnerUserID: 8, IsActive: true, AccessToken: "sk-proj-fixture"}
	if _, ok := codexTicketAccount(token); ok {
		t.Fatal("key eligible for Codex ticket")
	}
	p := newProxyPipelineTestHarness(t, "https://codex.invalid", 1, &fakeProxyStore{tokens: []store.Token{token}})
	if len(p.tokens.AvailablePlansForOwner(8)) != 0 {
		t.Fatal("API key included in Codex catalog scan")
	}
}
