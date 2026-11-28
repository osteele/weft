package dataloc

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// hfWhoamiURL is the read-only Hugging Face identity endpoint the doctor uses
// to validate stored HF tokens. Overridable for testing.
var hfWhoamiURL = "https://huggingface.co/api/whoami-v2"

// hfWhoamiHTTPClient is the HTTP client used for whoami probes (overridable
// for testing).
var hfWhoamiHTTPClient = &http.Client{Timeout: 10 * time.Second}

// ProbeHFToken validates a Hugging Face token against the read-only whoami
// endpoint and returns the account name it authenticates as. The error text
// names the HTTP status or transport failure, never the token. A 401/403 is
// an auth rejection; any transport failure (including a timeout) is an
// availability problem, not evidence about the token.
func ProbeHFToken(token string) (account string, statusCode int, err error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", 0, fmt.Errorf("probe: missing HF token")
	}
	req, err := http.NewRequest(http.MethodGet, hfWhoamiURL, nil)
	if err != nil {
		return "", 0, fmt.Errorf("probe: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", "weft-secret-doctor")
	resp, err := hfWhoamiHTTPClient.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("probe: request failed: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", resp.StatusCode, fmt.Errorf("probe: read response: %w", err)
	}
	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return "", resp.StatusCode, fmt.Errorf("probe: HTTP %d: token rejected by the Hub", resp.StatusCode)
	default:
		detail := strings.TrimSpace(string(body))
		if len(detail) > 200 {
			detail = detail[:200]
		}
		return "", resp.StatusCode, fmt.Errorf("probe: HTTP %d: %s", resp.StatusCode, detail)
	}
	var whoami struct {
		Name  string `json:"name"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &whoami); err != nil {
		return "", resp.StatusCode, fmt.Errorf("probe: decode whoami response: %w", err)
	}
	if whoami.Error != "" {
		return "", resp.StatusCode, fmt.Errorf("probe: %s", whoami.Error)
	}
	return whoami.Name, resp.StatusCode, nil
}
