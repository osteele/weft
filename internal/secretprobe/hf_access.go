package secretprobe

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Hugging Face per-repository access verdicts for `weft secret hf-access`.
// They are distinct from the doctor's valid/invalid vocabulary: a token can
// be perfectly valid (whoami-v2) yet lack access to one gated repository,
// and a repository the Hub will not discuss must never read as a broken
// token. Only an explicit Hub rejection is denied; everything short of a
// successful auth-check answer is unknown.
const (
	HFAccessAllowed = "allowed"
	HFAccessDenied  = "denied"
	HFAccessUnknown = "unknown"
)

// hfAccessProbeTimeout bounds the single auth-check request per model.
const hfAccessProbeTimeout = 10 * time.Second

var (
	// hfAccessBaseURL is the Hugging Face host the auth-check endpoint is
	// resolved against (overridable for testing).
	hfAccessBaseURL = "https://huggingface.co"
	// hfAccessClient performs the one bounded auth-check request. Redirects
	// are never followed: an unauthenticated Hub URL can redirect to a login
	// page whose HTTP 200 must never read as access granted.
	hfAccessClient = &http.Client{
		Timeout:       hfAccessProbeTimeout,
		CheckRedirect: hfAccessNoRedirect,
	}
)

// hfAccessNoRedirect stops at the redirect response itself instead of
// following it, so a redirect can never launder into a misleading HTTP 200.
func hfAccessNoRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func hfAllowed(detail string) Outcome { return Outcome{Status: HFAccessAllowed, Detail: detail} }
func hfDenied(detail string) Outcome  { return Outcome{Status: HFAccessDenied, Detail: detail} }
func hfUnknown(detail string) Outcome { return Outcome{Status: HFAccessUnknown, Detail: detail} }

// HFAccess reports whether token can access the Hugging Face model repo
// modelID with exactly one bounded authenticated GET of
// /api/models/{repo_id}/auth-check. It never retries, never follows
// redirects, downloads nothing, and returns neither the response body nor
// the token.
//
// A 2xx is allowed. HTTP 401 and 403 explicitly deny this request, without
// establishing why the credential or repository access was rejected. Other
// statuses are unknown; a 404 cannot distinguish an absent repository from
// one this credential cannot see.
func HFAccess(ctx context.Context, modelID, token string) Outcome {
	modelID = strings.TrimSpace(modelID)
	if !hfRepoIDPathSafe(modelID) {
		return hfUnknown("not a valid Hugging Face model repo ID; not probed")
	}
	if strings.TrimSpace(token) == "" {
		return hfUnknown("no stored HF credential to check with; not probed")
	}

	endpoint := strings.TrimRight(hfAccessBaseURL, "/") + "/api/models/" + modelID + "/auth-check"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return hfUnknown(redactValue(fmt.Sprintf("build auth-check request for %s: %v", modelID, err), token))
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "weft-secret-hf-access")

	resp, err := hfAccessClient.Do(req)
	if err != nil {
		// Transport failures and timeouts say nothing about access.
		return hfUnknown(redactValue(fmt.Sprintf("auth-check request for %s failed: %v", modelID, err), token))
	}
	defer resp.Body.Close()
	// Bounded drain only: the verdict is the status code, and the body (or a
	// redirect target) must never reach output.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return hfAllowed(redactValue(fmt.Sprintf("auth-check granted access to %s", modelID), token))
	case resp.StatusCode == http.StatusUnauthorized:
		return hfDenied(redactValue(fmt.Sprintf("auth-check rejected the credential for %s (HTTP 401): the stored token was not accepted", modelID), token))
	case resp.StatusCode == http.StatusForbidden:
		return hfDenied(redactValue(fmt.Sprintf("auth-check denied repository access for %s (HTTP 403)", modelID), token))
	case resp.StatusCode == http.StatusNotFound:
		return hfUnknown(fmt.Sprintf("auth-check returned HTTP 404 for %s: the repository is not visible to this credential or does not exist; this is not proof the model is absent", modelID))
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return hfUnknown(fmt.Sprintf("auth-check for %s redirected (HTTP %d); redirects are not followed, access not determined", modelID, resp.StatusCode))
	case resp.StatusCode == http.StatusTooManyRequests:
		return hfUnknown(fmt.Sprintf("auth-check returned HTTP 429 (rate limited) for %s; access not determined", modelID))
	default:
		return hfUnknown(fmt.Sprintf("auth-check returned HTTP %d for %s; access not determined", resp.StatusCode, modelID))
	}
}

// Validate the request path, not inference heuristics that discard legitimate
// repository names containing words such as "checkpoint".
func hfRepoIDPathSafe(modelID string) bool {
	owner, name, qualified := strings.Cut(modelID, "/")
	if !qualified {
		name = owner
	}
	if name == "" || name == "." || name == ".." {
		return false
	}
	if qualified && (owner == "" || owner == "." || owner == ".." || strings.Contains(name, "/")) {
		return false
	}
	for _, r := range modelID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case '-', '_', '.', '/':
		default:
			return false
		}
	}
	return true
}
