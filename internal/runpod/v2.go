package runpod

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const v2Endpoint = "https://api.runpod.io/v2"

var v2EndpointURL = v2Endpoint
var v2HTTPClient = &http.Client{Timeout: 30 * time.Second}

// v2Problem is RunPod's RFC 9457 application/problem+json error body.
type v2Problem struct {
	Title  string   `json:"title"`
	Status int      `json:"status"`
	Detail string   `json:"detail"`
	Errors []string `json:"errors"`
}

func (p *v2Problem) Error() string {
	if p.Detail != "" {
		return fmt.Sprintf("runpod v2 HTTP %d: %s", p.Status, p.Detail)
	}
	return fmt.Sprintf("runpod v2 HTTP %d: %s", p.Status, p.Title)
}

// v2Request retries a rate limit at most three times, sending credentials
// only in the Authorization header.
func v2Request(ctx context.Context, method, path string, body any, out any) error {
	return v2RequestTo(ctx, v2EndpointURL, method, path, body, out)
}

func v2RequestTo(ctx context.Context, base, method, path string, body any, out any) error {
	key, err := readAPIKey()
	if err != nil {
		return err
	}
	var data []byte
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	endpoint := strings.TrimRight(base, "/") + "/" + strings.TrimLeft(path, "/")
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(data))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := v2HTTPClient.Do(req)
		if err != nil {
			return fmt.Errorf("runpod v2 %s: %w", method, err)
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			seconds, parseErr := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After")))
			_ = resp.Body.Close()
			if parseErr != nil || seconds < 0 {
				seconds = 1
			}
			if seconds > 5 {
				seconds = 5
			}
			timer := time.NewTimer(time.Duration(seconds) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			var problem v2Problem
			_ = json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&problem)
			_ = resp.Body.Close()
			problem.Status = resp.StatusCode
			return &problem
		}
		if out != nil {
			err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out)
		}
		_ = resp.Body.Close()
		if err != nil {
			return fmt.Errorf("runpod v2 %s: decode response: %w", method, err)
		}
		return nil
	}
	return fmt.Errorf("runpod v2: rate limit retries exhausted")
}

func v2ResourcePath(prefix, id string) string {
	return prefix + "/" + url.PathEscape(id)
}

// v2Pages collects a resource's complete cursor-paginated response. An
// incomplete page is an error, never evidence that an item is absent.
func v2Pages(ctx context.Context, path, collection string) ([]map[string]any, error) {
	result := make([]map[string]any, 0)
	seen := make(map[string]bool)
	cursor := ""
	for {
		pagePath := path
		if cursor != "" {
			separator := "?"
			if strings.Contains(path, "?") {
				separator = "&"
			}
			pagePath += separator + "cursor=" + url.QueryEscape(cursor)
		}
		var page map[string]json.RawMessage
		if err := v2Request(ctx, http.MethodGet, pagePath, nil, &page); err != nil {
			return nil, err
		}
		if page == nil {
			return nil, fmt.Errorf("runpod v2 %s: null page", path)
		}
		var items []map[string]any
		if len(page[collection]) == 0 || string(page[collection]) == "null" {
			return nil, fmt.Errorf("runpod v2 %s: missing %s", path, collection)
		}
		if err := json.Unmarshal(page[collection], &items); err != nil {
			return nil, err
		}
		if items == nil {
			return nil, fmt.Errorf("runpod v2 %s: null %s", path, collection)
		}
		for _, item := range items {
			if item == nil {
				return nil, fmt.Errorf("runpod v2 %s: null %s entry", path, collection)
			}
		}
		result = append(result, items...)
		var pagination struct {
			NextCursor  *string `json:"nextCursor"`
			HasNextPage *bool   `json:"hasNextPage"`
		}
		if len(page["pagination"]) == 0 || string(page["pagination"]) == "null" {
			return nil, fmt.Errorf("runpod v2 %s: missing pagination", path)
		}
		if err := json.Unmarshal(page["pagination"], &pagination); err != nil {
			return nil, err
		}
		if pagination.HasNextPage == nil {
			return nil, fmt.Errorf("runpod v2 %s: missing hasNextPage", path)
		}
		if !*pagination.HasNextPage {
			return result, nil
		}
		if pagination.NextCursor == nil || *pagination.NextCursor == "" || seen[*pagination.NextCursor] {
			return nil, fmt.Errorf("runpod v2 %s: invalid nextCursor", path)
		}
		cursor = *pagination.NextCursor
		seen[cursor] = true
	}
}

func podFromV2(obj map[string]any) Pod {
	pod := Pod{
		ID:          firstString(obj, "id"),
		Name:        firstString(obj, "name"),
		Status:      firstString(obj, "status"),
		DataCenter:  firstString(obj, "dataCenterId"),
		CostPerHour: firstFloat(obj, "cost"),
	}
	if gpu, ok := obj["gpu"].(map[string]any); ok {
		pod.GPUType = firstString(gpu, "id")
		pod.GPUCount = firstInt(gpu, "count")
	}
	if ssh, ok := obj["ssh"].(map[string]any); ok {
		if direct, ok := ssh["direct"].(map[string]any); ok {
			pod.SSHHost = firstString(direct, "host")
			pod.SSHPort = firstInt(direct, "port")
		}
	}
	// v2 contains no physical-machine identity: dataCenterId is a location,
	// not a host. Never infer machine identity from the SSH host or GPU type.
	return pod
}
