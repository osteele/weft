package runpod

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

func decodeJSONArray(data []byte) ([]map[string]any, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	if payload := extractJSONPayload(trimmed, '[', ']'); payload != "" {
		trimmed = payload
	}
	var arr []map[string]any
	if err := json.Unmarshal([]byte(trimmed), &arr); err != nil {
		return nil, err
	}
	return arr, nil
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	if payload := extractJSONPayload(trimmed, '{', '}'); payload != "" {
		trimmed = payload
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func extractJSONPayload(s string, start, end byte) string {
	if s == "" {
		return ""
	}
	if s[0] == start {
		return s
	}
	i := strings.IndexByte(s, start)
	j := strings.LastIndexByte(s, end)
	if i == -1 || j == -1 || j < i {
		return ""
	}
	return strings.TrimSpace(s[i : j+1])
}

func firstString(data map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := data[key]; ok {
			switch vv := v.(type) {
			case string:
				if strings.TrimSpace(vv) != "" {
					return vv
				}
			case float64:
				if vv == float64(int64(vv)) {
					return strconv.FormatInt(int64(vv), 10)
				}
			case []any:
				parts := make([]string, 0, len(vv))
				for _, item := range vv {
					if s, ok := item.(string); ok {
						parts = append(parts, s)
					}
				}
				if joined := strings.Join(parts, " "); strings.TrimSpace(joined) != "" {
					return joined
				}
			}
		}
	}
	return ""
}

func firstFloat(data map[string]any, keys ...string) float64 {
	for _, key := range keys {
		if v, ok := data[key]; ok {
			switch vv := v.(type) {
			case float64:
				return vv
			case int64:
				return float64(vv)
			case int:
				return float64(vv)
			case json.Number:
				f, _ := vv.Float64()
				return f
			case string:
				f, err := strconv.ParseFloat(vv, 64)
				if err == nil {
					return f
				}
			}
		}
	}
	return 0
}

func firstInt(data map[string]any, keys ...string) int {
	for _, key := range keys {
		if v, ok := data[key]; ok {
			switch vv := v.(type) {
			case float64:
				return int(vv)
			case int:
				return vv
			case int64:
				return int(vv)
			case json.Number:
				i, _ := vv.Int64()
				return int(i)
			case string:
				i, err := strconv.Atoi(vv)
				if err == nil {
					return i
				}
			}
		}
	}
	return 0
}

func isOfferUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrTemplateNotFound) {
		return false
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "no longer exists"):
		return true
	case strings.Contains(msg, "offer unavailable"):
		return true
	case strings.Contains(msg, "offer") && strings.Contains(msg, "unavailable"):
		return true
	case strings.Contains(msg, "gpu") && strings.Contains(msg, "unavailable"):
		return true
	case strings.Contains(msg, "no longer any instances available"):
		return true
	case strings.Contains(msg, "no instances available"):
		return true
	case strings.Contains(msg, "something went wrong") && strings.Contains(msg, "try again later"):
		return true
	// RunPod's host-out-of-stock rejection: a specific machine that backs the
	// chosen offer can't actually accept the pod. The remedy is the same as
	// for unavailable offers — try a different machine. Require both clauses
	// to fire together so generic advisory text ("try a different machine
	// type") in flag-parse or template-mismatch errors doesn't get misclassified.
	case strings.Contains(msg, "does not have the resources") &&
		strings.Contains(msg, "try a different machine"):
		return true
	default:
		return false
	}
}
