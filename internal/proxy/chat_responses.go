package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/yym68686/oaix/internal/egress"
	"github.com/yym68686/oaix/internal/protocol/sse"
)

// Only the Codex backend lacks a sibling /chat/completions route. Never
// rewrite the original document, which a later API-key attempt may need.
func (p *Pipeline) chatViaResponses(intent RequestIntent) bool {
	if intent.Endpoint != "/v1/chat/completions" || intent.UpstreamEndpoint != "" || strings.TrimSpace(p.cfg.Upstream.ChatCompletionsURL) != "" {
		return false
	}
	u, err := url.Parse(p.cfg.Upstream.ResponsesURL)
	return err == nil && strings.HasSuffix(strings.TrimRight(u.Path, "/"), "/codex/responses")
}

func prepareChatAttempt(attempt *Attempt) (bool, error) {
	doc := attempt.Document
	if doc == nil {
		doc = newRequestDocument(attempt.Body, "")
	}
	chat, err := doc.StrictObject()
	if err != nil {
		return false, err
	}
	if n, ok := coerceInt(chat["n"]); ok && n != 1 {
		return false, errors.New("Codex chat supports one choice per request")
	}
	input, err := chatInput(listValue(chat["messages"]))
	if err != nil {
		return false, err
	}
	body := map[string]any{"model": chat["model"], "input": input, "stream": true}
	for _, key := range []string{"service_tier", "reasoning", "parallel_tool_calls", "prompt_cache_key", "include", "tool_choice", "text"} {
		if value, ok := chat[key]; ok {
			body[key] = value
		}
	}
	if effort := text(chat["reasoning_effort"]); effort != "" {
		body["reasoning"] = map[string]any{"effort": effort}
	}
	if format, ok := chat["response_format"].(map[string]any); ok {
		if schema, ok := format["json_schema"].(map[string]any); ok {
			format = cloneMap(schema)
			format["type"] = "json_schema"
		}
		body["text"] = map[string]any{"format": format}
	}
	var tools []any
	for _, raw := range listValue(chat["tools"]) {
		tool, _ := raw.(map[string]any)
		if function, ok := tool["function"].(map[string]any); ok {
			tool = cloneMap(function)
			tool["type"] = "function"
		}
		tools = append(tools, tool)
	}
	if len(tools) > 0 {
		body["tools"] = tools
	}
	if choice, ok := chat["tool_choice"].(map[string]any); ok {
		if fn, ok := choice["function"].(map[string]any); ok {
			body["tool_choice"] = map[string]any{"type": "function", "name": fn["name"]}
		}
	}
	attempt.Intent.UpstreamEndpoint = "/v1/responses"
	attempt.Document = &RequestDocument{}
	attempt.Document.ReplaceObject(body)
	opts, _ := chat["stream_options"].(map[string]any)
	return opts["include_usage"] == true, prepareResponsesDocument(attempt.Document, &attempt.Intent)
}

func chatInput(messages []any) ([]any, error) {
	if len(messages) == 0 {
		return nil, errors.New("messages must be a non-empty array")
	}
	input := make([]any, 0, len(messages))
	for _, raw := range messages {
		message, _ := raw.(map[string]any)
		role := text(message["role"])
		content := message["content"]
		switch role {
		case "tool":
			output, ok := content.(string)
			if !ok {
				encoded, err := json.Marshal(content)
				if err != nil {
					return nil, err
				}
				output = string(encoded)
			}
			input = append(input, map[string]any{"type": "function_call_output", "call_id": message["tool_call_id"], "output": output})
			continue
		case "system":
			role = "developer"
		case "developer", "user", "assistant":
		default:
			return nil, fmt.Errorf("unsupported chat message role %q", role)
		}
		if parts, ok := content.([]any); ok {
			converted := make([]any, 0, len(parts))
			for _, rawPart := range parts {
				part, _ := rawPart.(map[string]any)
				switch text(part["type"]) {
				case "text":
					kind := "input_text"
					if role == "assistant" {
						kind = "output_text"
					}
					converted = append(converted, map[string]any{"type": kind, "text": part["text"]})
				case "image_url":
					image, _ := part["image_url"].(map[string]any)
					converted = append(converted, map[string]any{"type": "input_image", "image_url": image["url"], "detail": firstNonEmpty(text(image["detail"]), "auto")})
				default:
					return nil, errors.New("unsupported chat content part")
				}
			}
			content = converted
		}
		if content != nil {
			input = append(input, map[string]any{"type": "message", "role": role, "content": content})
		}
		for _, rawCall := range listValue(message["tool_calls"]) {
			call, _ := rawCall.(map[string]any)
			fn, ok := call["function"].(map[string]any)
			if !ok || role != "assistant" {
				return nil, errors.New("expected assistant function call")
			}
			input = append(input, map[string]any{"type": "function_call", "call_id": call["id"], "name": fn["name"], "arguments": fn["arguments"]})
		}
	}
	if len(input) == 0 {
		return nil, errors.New("messages have no content")
	}
	return input, nil
}

func chatUsage(response map[string]any) map[string]any {
	usage, ok := response["usage"].(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]any)
	for _, key := range []string{"input_tokens", "output_tokens", "total_tokens", "input_tokens_details", "output_tokens_details"} {
		if v, ok := usage[key]; ok {
			key = strings.Replace(key, "input_", "prompt_", 1)
			key = strings.Replace(key, "output_", "completion_", 1)
			out[key] = v
		}
	}
	return out
}

func chatMessage(response map[string]any) (map[string]any, string) {
	message := map[string]any{"role": "assistant", "content": nil}
	var content, refusal strings.Builder
	var calls []map[string]any
	finish := "stop"
	for _, raw := range listValue(response["output"]) {
		item, _ := raw.(map[string]any)
		switch item["type"] {
		case "message":
			for _, rawPart := range listValue(item["content"]) {
				part, _ := rawPart.(map[string]any)
				if value, ok := part["text"].(string); ok && part["type"] == "output_text" {
					content.WriteString(value)
				}
				if value, ok := part["refusal"].(string); ok {
					refusal.WriteString(value)
				}
			}
		case "function_call":
			calls = append(calls, map[string]any{"id": item["call_id"], "type": "function", "function": map[string]any{"name": item["name"], "arguments": item["arguments"]}})
		}
	}
	if content.Len() > 0 {
		message["content"] = content.String()
	}
	if refusal.Len() > 0 {
		message["refusal"] = refusal.String()
	}
	if len(calls) > 0 {
		message["tool_calls"] = calls
		finish = "tool_calls"
	}
	if response["status"] == "incomplete" {
		finish = "length"
		if detail, ok := response["incomplete_details"].(map[string]any); ok && detail["reason"] == "content_filter" {
			finish = "content_filter"
		}
	}
	return message, finish
}

// Codex always streams. Forward text as it arrives, and emit complete tool
// calls once at the terminal event. A truncated stream must never become a 200
// with a synthetic completion, nor be retried after output was sent.
func (p *Pipeline) writeChatResponses(w http.ResponseWriter, resp *http.Response, attempt Attempt, includeUsage bool) (AttemptResult, error) {
	result := AttemptResult{Status: resp.StatusCode}
	model, created := attempt.Intent.Model, int(time.Now().Unix())
	id := fmt.Sprintf("chatcmpl-%x", time.Now().UnixNano())
	stream := attempt.Intent.Stream
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/json")
	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
	}
	emit := func(delta map[string]any, finish any, usage map[string]any) error {
		key, object := "message", "chat.completion"
		if stream {
			key, object = "delta", "chat.completion.chunk"
			if !result.Committed && delta != nil {
				delta["role"] = "assistant"
			}
		}
		packet := map[string]any{"id": id, "created": created, "model": model, "object": object}
		choices := []any{}
		if delta != nil {
			choices = append(choices, map[string]any{"index": 0, key: delta, "finish_reason": finish})
		}
		packet["choices"] = choices
		if usage != nil || (stream && includeUsage) {
			packet["usage"] = usage
		}
		raw, err := json.Marshal(packet)
		if err != nil {
			return err
		}
		if !result.Committed {
			result.Committed = true
			result.StreamState.DownstreamStarted = stream
			w.WriteHeader(resp.StatusCode)
		}
		if stream {
			return writeDownstreamStreamEvent(w, nil, bufferedStreamEvent{raw: sse.Encode("", raw)}, true)
		}
		_, err = w.Write(raw)
		return err
	}
	items := map[int]map[string]any{}
	var unindexed []map[string]any
	var partial strings.Builder
	var sentText bool
	parser := sse.NewParser(int(p.cfg.Upstream.NonStreamMaxResponseBytes))
	err := parser.Parse(responseContext(resp), resp.Body, func(event sse.Event) error {
		payload := parseEventPayload(event)
		typ := eventType(event, payload)
		egress.ObserveSSE(responseContext(resp), typ, payloadSequenceNumber(payload))
		if status, msg, failed := responseFailureStatus(payload); failed {
			result.Status = status
			result.ErrorBody = cloneBytes(event.Data)
			return errors.New(msg)
		}
		if !result.Committed {
			trackResponseSnapshot(payload, &result.ResponseID, &model, &created)
			if result.ResponseID != "" {
				id = "chatcmpl-" + strings.TrimPrefix(result.ResponseID, "resp_")
			}
		}
		switch typ {
		case "response.failed", "error":
			return errors.New("upstream chat request failed")
		case "response.output_text.delta":
			delta, _ := payload["delta"].(string)
			if delta == "" {
				return nil
			}
			if result.FirstTokenAt == nil {
				now := time.Now().UTC()
				result.FirstTokenAt = &now
			}
			if stream {
				sentText = true
				return emit(map[string]any{"content": delta}, nil, nil)
			}
			if limit := p.cfg.Upstream.NonStreamMaxResponseBytes; limit > 0 && int64(partial.Len()+len(delta)) > limit {
				return errors.New("chat response exceeds body limit")
			}
			partial.WriteString(delta)
		case "response.output_item.done":
			collectResponsesOutputItemDone(payload, items, &unindexed)
		case "response.completed", "response.incomplete":
			patched, _ := patchCompletedOutputFromOutputItems(payload, items, unindexed).(map[string]any)
			response, ok := patched["response"].(map[string]any)
			if !ok || response["status"] == "failed" {
				return errors.New("invalid terminal chat response")
			}
			if typ == "response.incomplete" {
				response["status"] = "incomplete"
			}
			if result.ResponseID == "" {
				result.ResponseID = text(response["id"])
			}
			result.Usage = extractUsageMetricsForPricingPolicy(response, attempt.Intent.Model, attempt.Intent.RequireFast, p.GPT6AstraLongContextPricingEnabled())
			message, finish := chatMessage(response)
			if message["content"] == nil && partial.Len() > 0 {
				message["content"] = partial.String()
			}
			if !sentText && message["content"] == nil && message["refusal"] == nil && finish == "stop" {
				return errors.New("upstream completed without chat output")
			}
			usage := chatUsage(response)
			if !stream {
				if err := emit(message, finish, usage); err != nil {
					return err
				}
			} else {
				delete(message, "role")
				if sentText || message["content"] == nil {
					delete(message, "content")
				}
				if calls, ok := message["tool_calls"].([]map[string]any); ok {
					for i, call := range calls {
						call["index"] = i
					}
				}
				if len(message) > 0 {
					if err := emit(message, nil, nil); err != nil {
						return err
					}
				}
				if err := emit(map[string]any{}, finish, nil); err != nil {
					return err
				}
				if includeUsage && usage != nil {
					if err := emit(nil, nil, usage); err != nil {
						return err
					}
				}
				if err := writeDownstreamStreamEvent(w, nil, bufferedStreamEvent{raw: sse.Encode("", []byte("[DONE]"))}, true); err != nil {
					return err
				}
			}
			return errStopSSE
		}
		return nil
	})
	if errors.Is(err, errStopSSE) {
		return result, nil
	}
	if err == nil {
		err = errors.New("upstream closed without terminal chat response")
	}
	if result.Status < 400 {
		result.Status = http.StatusBadGateway
	}
	result.Retry = !result.Committed && retryableStatus(result.Status)
	if result.Committed && stream {
		var delivery streamDeliveryOperationError
		if !errors.As(err, &delivery) {
			writeSSEErrorEvent(w, result.Status, err.Error())
		}
	}
	return result, err
}
