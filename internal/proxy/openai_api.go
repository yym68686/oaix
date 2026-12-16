package proxy

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/yym68686/oaix/internal/protocol/openai"
)

// Only OAIX's public API routes may receive a platform key. Never derive the
// host from an import, the caller's headers, or the Codex upstream config.
func openAIURL(intent RequestIntent) (string, error) {
	switch intent.Endpoint {
	case "/v1/responses", "/v1/responses/compact", "/v1/chat/completions", "/v1/images/generations", "/v1/images/edits":
		return openai.APIOrigin + intent.Endpoint, nil
	case "/v1/responses/{id}", "/v1/responses/{id}/cancel":
		suffix := ""
		if strings.HasSuffix(intent.Endpoint, "/cancel") {
			suffix = "/cancel"
		}
		id := strings.TrimSuffix(intent.UpstreamSuffix, suffix)
		if id != "" && id != "." && id != ".." && !strings.Contains(id, "/") {
			return openai.APIOrigin + "/v1/responses/" + url.PathEscape(id) + suffix, nil
		}
	}
	return "", errors.New("unsupported OpenAI API route")
}

func openAIRequest(r *http.Request, attempt Attempt) (*http.Request, error) {
	endpoint, err := openAIURL(attempt.Intent)
	if err != nil {
		return nil, err
	}
	body := attempt.Body
	if attempt.Intent.Stream && (attempt.Intent.Endpoint == "/v1/responses" || attempt.Intent.Endpoint == "/v1/chat/completions") {
		document := newRequestDocument(body, "")
		payload, err := document.StrictObject()
		if err != nil {
			return nil, err
		}
		if payload["stream"] != true {
			payload["stream"] = true
			document.MarkDirty()
			body, err = document.Bytes()
			if err != nil {
				return nil, err
			}
		}
	}
	if attempt.Intent.RequireFast {
		body, err = canonicalizeFastServiceTier(body)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(r.Context(), attempt.Method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+attempt.Claim.AccessToken())
	req.Header.Set("Content-Type", contentType(r.Header.Get("Content-Type")))
	req.Header.Set("Accept", "application/json")
	if attempt.Intent.Stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	req.Header.Set("X-Client-Request-Id", attempt.RequestID)
	return req, nil
}
