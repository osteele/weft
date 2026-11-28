// Package secretprobe runs bounded, read-only provider probes for
// `weft secret doctor`. Every probe distinguishes three outcomes: a
// successful check, an explicit auth rejection, and everything else
// (transport failures, timeouts, unexpected statuses), which is always
// "unknown" — a timeout never reads as an invalid credential, and an
// unreachable provider never reads as unused.
//
// Probes never provision, rotate, or spend: each one is a single GET (or a
// flyctl identity command) against an existing account.
package secretprobe

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/llm"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/sysload"
	"github.com/osteele/weft/internal/vastai"
)

// Probe statuses.
const (
	StatusValid   = "valid"
	StatusInvalid = "invalid"
	StatusUnknown = "unknown"
)

// Outcome classifies one probe. Detail is redacted and safe to print.
type Outcome struct {
	Status string `json:"status"`
	Detail string `json:"detail"`
}

func valid(detail string) Outcome { return Outcome{Status: StatusValid, Detail: detail} }
func invalid(detail string) Outcome {
	return Outcome{Status: StatusInvalid, Detail: detail}
}
func unknown(detail string) Outcome { return Outcome{Status: StatusUnknown, Detail: detail} }

func redact(text string) string { return secrets.RedactText(text) }
func redactValue(text, value string) string {
	if value != "" {
		text = strings.ReplaceAll(text, value, "[REDACTED]")
	}
	return redact(text)
}

var (
	hfProbe               = dataloc.ProbeHFToken
	vastProbe             = vastai.ProbeAPIKey
	openRouterBaseURL     = llm.DefaultOpenRouterBaseURL
	openRouterProbeClient = &http.Client{Timeout: 10 * time.Second}
	flyWhoami             = runFlyWhoami
)

// HF validates a Hugging Face token with the read-only whoami endpoint.
func HF(token string) Outcome {
	account, status, err := hfProbe(token)
	switch {
	case err == nil && status >= 200 && status < 300:
		detail := "whoami-v2 accepted the token"
		if account != "" {
			detail = "whoami-v2: " + account
		}
		return valid(redactValue(detail, token))
	case status == 401:
		return invalid("whoami-v2 rejected authentication (HTTP 401)")
	default:
		// Transport failures (status 0), timeouts, and unexpected statuses
		// say nothing about the token.
		if err == nil {
			return unknown(fmt.Sprintf("whoami-v2 returned HTTP %d; authentication not verified", status))
		}
		return unknown(redactValue(err.Error(), token))
	}
}

// Vast validates a Vast.ai key with the read-only current-user endpoint.
func Vast(apiKey string) Outcome {
	status, err := vastProbe(apiKey)
	switch {
	case err == nil && status >= 200 && status < 300:
		return valid("current-user endpoint accepted the key")
	case status == 401:
		return invalid("provider rejected authentication (HTTP 401)")
	case err == nil:
		return unknown(fmt.Sprintf("current-user endpoint returned HTTP %d", status))
	default:
		return unknown(redactValue(err.Error(), apiKey))
	}
}

// OpenRouter validates an OpenRouter key with the read-only /key endpoint.
func OpenRouter(apiKey string) Outcome {
	status, err := llm.ProbeAPIKey(openRouterBaseURL, apiKey, openRouterProbeClient)
	switch {
	case err == nil && status >= 200 && status < 300:
		return valid("/key endpoint accepted the key")
	case status == 401:
		return invalid("provider rejected authentication (HTTP 401)")
	default:
		if err == nil {
			return unknown(fmt.Sprintf("/key endpoint returned HTTP %d; authentication not verified", status))
		}
		return unknown(redactValue(err.Error(), apiKey))
	}
}

var flyAuthRejectedMarkers = []string{
	"unauthorized",
	"not authenticated",
	"invalid token",
	"token has expired",
}

// Fly validates a Fly.io access token with `flyctl auth whoami`, run with the
// token in the process environment (never in argv). flyctl missing or
// failing for other reasons reads as unknown, not invalid.
func Fly(token string) Outcome {
	detail, err := flyWhoami(token)
	if err == nil {
		return valid(redactValue(strings.TrimSpace(detail), token))
	}
	// Only an explicit flyctl error line rejecting authentication counts.
	// Transport diagnostics may contain incidental status digits or words.
	for _, line := range strings.Split(detail, "\n") {
		line = strings.ToLower(strings.TrimSpace(line))
		if !strings.HasPrefix(line, "error: ") {
			continue
		}
		message := strings.TrimPrefix(line, "error: ")
		for _, marker := range flyAuthRejectedMarkers {
			if strings.HasPrefix(message, marker) {
				return invalid(redactValue(detail, token))
			}
		}
	}
	return unknown(redactValue(detail, token))
}

func runFlyWhoami(token string) (string, error) {
	bin, err := exec.LookPath("flyctl")
	if err != nil {
		return "", fmt.Errorf("flyctl not found in PATH; cannot probe the token")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sysload.ScaleBudget(15*time.Second))
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "auth", "whoami")
	cmd.Env = append(os.Environ(), "FLY_ACCESS_TOKEN="+token)
	out, err := cmd.CombinedOutput()
	detail := strings.TrimSpace(string(out))
	if detail == "" {
		detail = "flyctl produced no output"
	}
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return detail, fmt.Errorf("flyctl auth whoami timed out")
		}
		return detail, fmt.Errorf("flyctl auth whoami failed: %v", err)
	}
	return detail, nil
}

// R2Pair validates an R2 access key pair against its configured endpoint and
// bucket with a single-object listing: credentials, endpoint, and bucket are
// all exercised, and nothing is written. Only an explicit authentication
// rejection (HTTP 401 or a recognized authentication error code) is invalid.
// A 404 means the bucket is not there
// (wrong account_id or bucket name) but does not prove the key works, and a
// generic 403 can be scope denial for a valid restricted key — both stay
// unknown with a diagnostic. Transport failures and timeouts are unknown.
func R2Pair(ctx context.Context, cfg r2.Config) Outcome {
	if cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return unknown("incomplete R2 pair: both access_key_id and secret_access_key are required")
	}
	client, err := r2.New(cfg)
	if err != nil {
		return unknown(redactValue(redactValue(err.Error(), cfg.AccessKeyID), cfg.SecretAccessKey))
	}
	probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, _, err = client.ListObjectsLimited(probeCtx, "", 1)
	if err == nil {
		return valid("bucket listing succeeded with this key pair")
	}
	var responseErr interface{ HTTPStatusCode() int }
	if errors.As(err, &responseErr) {
		status := responseErr.HTTPStatusCode()
		switch status {
		case 401:
			return invalid("R2 rejected authentication (HTTP 401)")
		case 403:
			var apiErr interface{ ErrorCode() string }
			if errors.As(err, &apiErr) {
				switch apiErr.ErrorCode() {
				case "InvalidAccessKeyId", "SignatureDoesNotMatch", "InvalidToken":
					return invalid("R2 explicitly rejected the key pair (" + apiErr.ErrorCode() + ")")
				}
			}
			return unknown("R2 returned HTTP 403; key may lack bucket scope, authentication not verified")
		case 404:
			return unknown(redactValue(redactValue(fmt.Sprintf("R2 bucket %q not found (HTTP 404); authentication not verified; check account_id/bucket", cfg.Bucket), cfg.AccessKeyID), cfg.SecretAccessKey))
		default:
			return unknown(redact(fmt.Sprintf("listing returned HTTP %d", status)))
		}
	}
	return unknown(redactValue(redactValue(err.Error(), cfg.AccessKeyID), cfg.SecretAccessKey))
}
