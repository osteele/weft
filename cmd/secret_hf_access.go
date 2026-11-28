package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/secretprobe"
	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

// secretHFAccessAPIVersion is the schema version of `weft secret hf-access --json`.
const secretHFAccessAPIVersion = "weft.secret.hf-access.v1"

// hfAccessSecretName is the stored staging credential hf-access checks: the
// same name applySecretEnv attaches as HF_TOKEN=secret:hf for HF inputs. No
// process HF_TOKEN, HF CLI token, or per-job override is consulted, and the
// credential is reported only by this reference — never by value or digest.
const hfAccessSecretName = "hf"

const hfAccessCredentialRef = secrets.RefPrefix + hfAccessSecretName

var secretHFAccessJSON bool

type secretHFAccessResult struct {
	Model  string `json:"model"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

type secretHFAccessReport struct {
	APIVersion string                 `json:"api_version"`
	Credential string                 `json:"credential"`
	Results    []secretHFAccessResult `json:"results"`
}

var secretHFAccessCmd = &cobra.Command{
	Use:   "hf-access <model-id>...",
	Short: "Check gated-model access with the stored hf secret",
	Long: `Check whether the stored staging HF credential can access Hugging Face
model repos, before any rental is allocated or weights are downloaded.

Each model gets exactly one bounded authenticated auth-check request
(GET https://huggingface.co/api/models/<model-id>/auth-check) sent with
secrets.Get("hf") — the credential applySecretEnv attaches as
HF_TOKEN=secret:hf when a job declares HF inputs. A process HF_TOKEN or the
HF CLI's own token is never consulted, the token is never printed, nothing
is downloaded, and no retry is made.

Per model the status is:

  allowed  auth-check accepted the request: this credential can read the repo
  denied   auth-check explicitly rejected authentication (HTTP 401) or
           repository access (HTTP 403)
  unknown  no verdict: no stored credential, an unreadable store, a transport
           failure or timeout, a redirect, a rate limit, a server error, or
           HTTP 404 — which cannot distinguish a repository that does not
           exist from one this credential cannot see, and is not proof the
           model is absent

Exit status is 0 only when every model is allowed; any denied or unknown
model exits nonzero after the report is printed. --json emits schema
weft.secret.hf-access.v1 and names the credential as secret:hf.

'weft secret doctor' validates the token itself via whoami-v2, which does
not establish access to gated repositories such as Gemma or Llama.`,
	Args:                  usageArgs(cobra.MinimumNArgs(1)),
	DisableFlagsInUseLine: true,
	SilenceUsage:          true,
	RunE:                  runSecretHFAccess,
}

func init() {
	secretCmd.AddCommand(secretHFAccessCmd)
	secretHFAccessCmd.Flags().BoolVar(&secretHFAccessJSON, "json", false, "Print the report as JSON (schema weft.secret.hf-access.v1)")
}

func runSecretHFAccess(cmd *cobra.Command, args []string) error {
	report := buildSecretHFAccessReport(cmd.Context(), args)
	if secretHFAccessJSON {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			return fmt.Errorf("encode hf-access report: %w", err)
		}
	} else {
		printSecretHFAccessReport(cmd, report)
	}
	denied, undetermined := countNonAllowed(report.Results)
	if denied+undetermined > 0 {
		return fmt.Errorf("%d of %d model(s) not confirmed accessible via %s (%d denied, %d unknown)",
			denied+undetermined, len(report.Results), hfAccessCredentialRef, denied, undetermined)
	}
	return nil
}

// buildSecretHFAccessReport checks each model independently with the default
// stored staging credential. A credential that is missing or unreadable
// yields unknown results — never a refusal by any model.
func buildSecretHFAccessReport(ctx context.Context, models []string) secretHFAccessReport {
	report := secretHFAccessReport{
		APIVersion: secretHFAccessAPIVersion,
		Credential: hfAccessCredentialRef,
		Results:    make([]secretHFAccessResult, 0, len(models)),
	}
	token, credentialDetail := storedHFAccessToken()
	for _, model := range models {
		if credentialDetail != "" {
			report.Results = append(report.Results, secretHFAccessResult{
				Model:  model,
				Status: secretprobe.HFAccessUnknown,
				Detail: redactHFAccessDetail(credentialDetail, token),
			})
			continue
		}
		outcome := secretprobe.HFAccess(ctx, model, token)
		report.Results = append(report.Results, secretHFAccessResult{
			Model:  model,
			Status: outcome.Status,
			Detail: redactHFAccessDetail(outcome.Detail, token),
		})
	}
	return report
}

// storedHFAccessToken reads the staging credential exactly as jobs receive
// it (secrets.Get("hf")). Missing reads as unknown-with-guidance; an
// unreadable store is likewise unknown, with the store error redacted.
func storedHFAccessToken() (token, detail string) {
	value, err := secrets.Get(hfAccessSecretName)
	switch {
	case err == nil:
		return value, ""
	case errors.Is(err, secrets.ErrNotFound):
		return "", fmt.Sprintf("no %q secret stored; run 'weft secret set %s' first", hfAccessSecretName, hfAccessSecretName)
	default:
		return "", fmt.Sprintf("reading the stored %q secret failed: %v", hfAccessSecretName, err)
	}
}

// redactHFAccessDetail scrubs the stored token value and any
// credential-shaped text from a detail before it reaches output. Details are
// otherwise fixed diagnostic phrases: response bodies, request URLs, and
// provider errors are never echoed.
func redactHFAccessDetail(detail, token string) string {
	if token != "" {
		detail = strings.ReplaceAll(detail, token, "<redacted>")
	}
	return secrets.RedactText(detail)
}

// printSecretHFAccessReport renders the per-model verdicts for humans. Every
// line names the checked model and one of allowed/denied/unknown so the
// three states never blur together.
func printSecretHFAccessReport(cmd *cobra.Command, report secretHFAccessReport) {
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "HF model access via %s:\n", report.Credential)
	for _, result := range report.Results {
		if result.Detail != "" {
			fmt.Fprintf(out, "  %-8s %s (%s)\n", result.Status, result.Model, result.Detail)
		} else {
			fmt.Fprintf(out, "  %-8s %s\n", result.Status, result.Model)
		}
	}
}

func countNonAllowed(results []secretHFAccessResult) (denied, undetermined int) {
	for _, result := range results {
		switch result.Status {
		case secretprobe.HFAccessAllowed:
		case secretprobe.HFAccessDenied:
			denied++
		default:
			undetermined++
		}
	}
	return denied, undetermined
}
