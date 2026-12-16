package importpayload

import (
	"regexp"
	"strings"
)

const OpenAIKeyMode = "openai_api_key"

// Check the shape only. Validity and model permissions are determined by
// OpenAI when the owner tests the key or makes a request.
var apiKeyPattern = regexp.MustCompile(`^sk-[A-Za-z0-9_-]+$`)

func IsOpenAIKey(value string) bool {
	value = strings.TrimSpace(value)
	return apiKeyPattern.MatchString(value) && !strings.HasPrefix(value, "sk-admin-") &&
		!strings.HasPrefix(value, "sk-ant-") && !strings.HasPrefix(value, "sk-or-") &&
		value != "sk-proj-" && value != "sk-svcacct-"
}

// OpenAIKeyPayload returns handled=true even for a malformed or masked key.
// Never let a rejected key fall through to the OAuth refresh endpoint.
func OpenAIKeyPayload(src map[string]any) (payload map[string]any, handled bool) {
	key := String(src, "OPENAI_API_KEY", "openai_api_key", "api_key", "apiKey")
	if key == "" {
		for _, field := range []string{"access_token", "accessToken", "token", "refresh_token", "refreshToken"} {
			if value := String(src, field); strings.HasPrefix(value, "sk-") {
				key = value
				break
			}
		}
	}
	if key == "" {
		return nil, false
	}
	if !IsOpenAIKey(key) || !OpenAIProvider(src) {
		return nil, true
	}
	// Whitelist metadata. A project key must not inherit an OAuth account,
	// refresh credential, custom upstream URL or sharing flag from a dump.
	out := map[string]any{"access_token": key, "auth_mode": OpenAIKeyMode, "type": OpenAIKeyMode, "plan_type": "openai_api"}
	for _, name := range []string{"source_file", "is_active", "_import_index"} {
		if value, ok := src[name]; ok {
			if name == "source_file" && strings.Contains(String(src, name), key) {
				continue
			}
			out[name] = value
		}
	}
	if src["disabled"] == true {
		out["is_active"] = false
	}
	return out, true
}

func OpenAIProvider(src map[string]any) bool {
	if platform := String(src, "platform", "provider"); platform != "" && !strings.EqualFold(platform, "openai") {
		return false
	}
	switch strings.TrimRight(String(src, "base_url", "baseURL", "baseUrl", "OPENAI_BASE_URL"), "/") {
	case "", "https://api.openai.com", "https://api.openai.com/v1":
		return true
	default:
		return false
	}
}
