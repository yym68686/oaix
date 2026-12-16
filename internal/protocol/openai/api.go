package openai

import (
	"regexp"
	"strings"
)

const APIOrigin = "https://api.openai.com"

// Authentication errors can echo the key, including partially masked forms.
var echoedKey = regexp.MustCompile(`sk-[a-zA-Z0-9_.*-]+`)

func RedactAPIKey(value, key string) string {
	if key != "" {
		value = strings.ReplaceAll(value, key, "[redacted]")
	}
	return echoedKey.ReplaceAllString(value, "[redacted]")
}
