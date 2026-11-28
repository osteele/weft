package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secretmigrate"
	"github.com/osteele/weft/internal/secretprobe"
	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

// doctorReportVersion is the schema version of `weft secret doctor --json`.
const doctorReportVersion = 1

var secretDoctorJSON bool

// knownHFSecretNames are weft's known Hugging Face token names. hf_token is
// reported as a suspected stale alias of hf, never deleted.
var knownHFSecretNames = []string{"hf", "hf_token"}

// builtinSecretUsage describes the names weft consumes without an explicit
// reference. Everything else must be referenced to count as used.
var builtinSecretUsage = map[string][]string{
	"hf": {
		"rental/donor instances receive HF_TOKEN when a job declares hf:/hf-dataset: inputs",
		"--hf-token / --hf-token-from attach HF_TOKEN=secret:hf",
	},
	"vast-rental": {
		"rental self-destruct fallback key (never the launcher account key)",
	},
	"vast": {
		"launcher Vast.ai identity (vastai CLI's own key files stay the fallback when unset)",
	},
}

// doctorUsageScan describes the reference-scan scope reported with every run.
const doctorUsageScan = "config.toml and legacy config.yaml credential fields, " +
	"~/.config/weft/config KEY=VALUE lines, fly-builder.env, weft's built-in " +
	"rental/launcher credential names, and the env_vars of the 500 most recent jobs"

type doctorCredential struct {
	Name       string   `json:"name"`
	Stored     bool     `json:"stored"`
	Used       bool     `json:"used"`
	Usage      []string `json:"usage"`
	Validation string   `json:"validation"`
	Detail     string   `json:"detail,omitempty"`
	Note       string   `json:"note,omitempty"`
}

type doctorReport struct {
	Version     int                `json:"version"`
	Backend     string             `json:"backend"`
	StorePath   string             `json:"store_path"`
	UsageScan   string             `json:"usage_scan"`
	Notes       []string           `json:"notes,omitempty"`
	Credentials []doctorCredential `json:"credentials"`
	Problems    int                `json:"problems"`
}

// probers carries the doctor's probe seams. Production wires the read-only
// provider probes; tests inject fakes.
type probers struct {
	hf         func(token string) secretprobe.Outcome
	vast       func(key string) secretprobe.Outcome
	openrouter func(key string) secretprobe.Outcome
	fly        func(token string) secretprobe.Outcome
	r2Pair     func(ctx context.Context, cfg r2.Config) secretprobe.Outcome
	jobEnvRefs func() (map[string]int, error)
}

func defaultProbers() probers {
	return probers{
		hf:         secretprobe.HF,
		vast:       secretprobe.Vast,
		openrouter: secretprobe.OpenRouter,
		fly:        secretprobe.Fly,
		r2Pair:     secretprobe.R2Pair,
		jobEnvRefs: scanJobEnvSecretRefs,
	}
}

// secretDoctorProbers is the seam tests use to replace the provider probes;
// production wires defaultProbers.
var secretDoctorProbers = defaultProbers

var secretDoctorCmd = &cobra.Command{
	Use:   "doctor",
	Short: "Check stored secrets: reachability, provider validity, and usage",
	Long: `Check every stored secret and report, per credential:

  - the backend holding it (macOS Keychain or the file store),
  - where weft references it (config.toml or legacy config.yaml credential
    fields, the legacy ~/.config/weft/config file, fly-builder.env, built-in
    rental/launcher names, or recent job env refs), and
  - whether the credential still works, via a bounded read-only provider
    probe: HF whoami, the Vast.ai current-user endpoint, OpenRouter's /key,
    ` + "`flyctl auth whoami`" + `, or a one-object R2 bucket listing per key pair.

Validation reads as valid (probe succeeded), invalid (the provider explicitly
rejected the credential), unknown (network failure, timeout, or a probe that
could not run — never treated as invalid), unvalidated (no read-only probe
exists for that credential), or missing (a config field references a name the
store does not have).

The built-in rental/launcher names are optional: only stored names and
explicitly referenced names are reported. Names nothing references are flagged
unused; unused names are never deleted.
The hf/hf_token alias pair is reported explicitly so a stale copy cannot hide
behind the current token. Custom job secrets without a known provider are
reported unvalidated, not valid. Probes never provision, rotate, or spend.`,
	Args:                  usageArgs(cobra.NoArgs),
	DisableFlagsInUseLine: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		report, err := buildDoctorReport(secretDoctorProbers())
		if err != nil {
			return err
		}
		if secretDoctorJSON {
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			if err := enc.Encode(report); err != nil {
				return fmt.Errorf("encode doctor report: %w", err)
			}
		} else {
			printDoctorReport(cmd, report)
		}
		if report.Problems > 0 {
			return fmt.Errorf("%d credential problem(s) found", report.Problems)
		}
		return nil
	},
}

// buildDoctorReport scans the store and every reference surface, probes what
// has a supported read-only probe, and assembles the report.
func buildDoctorReport(p probers) (doctorReport, error) {
	report := doctorReport{
		Version:   doctorReportVersion,
		Backend:   secrets.Backend(),
		StorePath: secrets.StorePath(),
		UsageScan: doctorUsageScan,
	}

	refs, notes, err := collectDoctorReferences(p)
	if err != nil {
		return report, err
	}
	report.Notes = scanNotes(notes)

	names, err := doctorSecretNames(refs)
	if err != nil {
		return report, err
	}

	pairResults := probeR2Pairs(p, refs.config)
	byName := make(map[string]doctorCredential, len(names))
	for _, name := range names {
		cred := doctorCredential{Name: name}
		cred.Usage = append([]string(nil), refs.usage[name]...)
		sort.Strings(cred.Usage)
		cred.Used = len(cred.Usage) > 0
		value, getErr := secrets.Get(name)
		switch {
		case getErr == nil:
			cred.Stored = true
		case errors.Is(getErr, secrets.ErrNotFound):
			cred.Validation = "missing"
			cred.Detail = "referenced but not present in the store"
			cred.Note = joinNotes(cred.Note, notes[name])
			byName[name] = cred
			continue
		default:
			cred.Validation = "unknown"
			cred.Detail = redactDoctorText(getErr.Error())
			cred.Note = joinNotes(cred.Note, notes[name])
			byName[name] = cred
			continue
		}
		cred.Validation, cred.Detail = probeCredential(p, refs, pairResults, name, value)
		cred.Detail = redactDoctorValue(cred.Detail, value)
		cred.Note = joinNotes(cred.Note, notes[name])
		byName[name] = cred
	}

	annotateAliases(byName)

	for _, name := range names {
		cred := byName[name]
		if !cred.Used && cred.Stored {
			scope := doctorUsageScan
			if _, jobScanFailed := notes["__scan__"]; jobScanFailed {
				scope += "; job env refs could not be scanned (see the report note)"
			}
			cred.Note = joinNotes(cred.Note, "unused within the available scan: no reference found in this scope (not a global unused verdict); scope: "+scope)
		}
		if cred.Validation == "invalid" || cred.Validation == "missing" {
			report.Problems++
		}
		report.Credentials = append(report.Credentials, cred)
	}
	return report, nil
}

// doctorReferences accumulates every reference surface.
type doctorReferences struct {
	// usage maps a secret name to the places that reference it.
	usage map[string][]string
	// config holds the config.toml/config.yaml credential references with
	// their field paths, for R2 pair probing.
	config []secretmigrate.ConfigReference
	// envKey maps a name to the env-file keys referencing it, for probe
	// selection (fly tokens, HF_TOKEN under other names).
	envKey map[string]string
	// llmRole tracks [llm] api_key provider provenance; conflicting roles
	// cannot safely be sent to any one provider's probe.
	llmRole map[string]string
}

func (d *doctorReferences) add(name, location string) {
	d.usage[name] = append(d.usage[name], location)
}

func (d *doctorReferences) recordEnvKey(name, key string) {
	old := d.envKey[name]
	if old == "" || old == key {
		d.envKey[name] = key
		return
	}
	if old == "__ambiguous__" {
		return
	}
	isOpenRouter := func(k string) bool {
		return k == "OPENROUTER_API_KEY" || k == "CLAUDE_OPENROUTER_API_KEY" || k == "CLAUDEM_OPENROUTER_API_KEY"
	}
	if isOpenRouter(old) && isOpenRouter(key) {
		d.envKey[name] = "OPENROUTER_API_KEY"
		return
	}
	d.envKey[name] = "__ambiguous__"
}

func collectDoctorReferences(p probers) (*doctorReferences, map[string]string, error) {
	refs := &doctorReferences{
		usage:   map[string][]string{},
		envKey:  map[string]string{},
		llmRole: map[string]string{},
	}
	notes := map[string]string{}

	// config.toml credential fields.
	configRefs, err := secretmigrate.ScanConfigReferences("")
	if err != nil {
		return refs, notes, err
	}
	refs.config = configRefs
	for _, ref := range configRefs {
		refs.add(ref.SecretName, ref.File+" "+ref.Location)
		if ref.Location == "llm.api_key" {
			role := ref.Provider
			if role == "" {
				role = "anthropic"
			}
			if previous := refs.llmRole[ref.SecretName]; previous != "" && previous != role {
				role = "ambiguous"
			}
			refs.llmRole[ref.SecretName] = role
		}
	}

	// Legacy KEY=VALUE config file.
	legacyRefs, err := secretmigrate.LegacyConfigReferences("")
	if err != nil {
		return refs, notes, err
	}
	for _, ref := range legacyRefs {
		refs.add(ref.SecretName, ref.Location)
		if key := envKeyOf(ref.Location); key != "" {
			refs.recordEnvKey(ref.SecretName, key)
		}
	}

	// fly-builder.env.
	envRefs, err := secretmigrate.EnvFileReferences("")
	if err != nil {
		return refs, notes, err
	}
	for _, ref := range envRefs {
		key := envKeyOf(ref.Location)
		if !strings.HasPrefix(key, "WEFT_") {
			continue
		} // loader ignores non-WEFT assignments
		refs.add(ref.SecretName, ref.Location)
		refs.recordEnvKey(ref.SecretName, key)
	}

	// Built-in consumers. The built-ins are optional features, not
	// requirements: a name counts as used only when the store actually holds
	// it, so a fresh store (or a Runpod-only setup with no HF jobs) is not
	// reported as missing three credentials. Explicit config, env-file, and
	// job references were added above regardless, and those still report
	// missing when the store lacks them. A non-not-found store observation
	// error keeps the usages so the credential is reported unknown rather
	// than silently disappearing from the report.
	for name, usages := range builtinSecretUsage {
		_, err := secrets.Get(name)
		switch {
		case err == nil, !errors.Is(err, secrets.ErrNotFound):
			for _, usage := range usages {
				refs.add(name, usage)
			}
		}
	}

	// Recent job env refs. A store that cannot be opened (or a machine with
	// no jobs database) narrows the scan; the report says so rather than
	// claiming completeness.
	if p.jobEnvRefs != nil {
		jobRefs, err := p.jobEnvRefs()
		if err != nil {
			notes["__scan__"] = fmt.Sprintf("job env refs not scanned: %v", err)
		}
		for name, count := range jobRefs {
			refs.add(name, fmt.Sprintf("job env refs in %d recent job(s)", count))
		}
	}
	return refs, notes, nil
}

// scanNotes extracts the report-level notes (the job-scan availability note).
func scanNotes(notes map[string]string) []string {
	var out []string
	if note, ok := notes["__scan__"]; ok {
		out = append(out, note)
	}
	return out
}

// envKeyOf extracts the KEY from a "<path> <KEY>" reference location.
func envKeyOf(location string) string {
	if idx := strings.LastIndex(location, " "); idx > 0 {
		return location[idx+1:]
	}
	return ""
}

// doctorSecretNames returns the sorted union of stored names and referenced
// names, probing weft-known names even when the store index omits them.
func doctorSecretNames(refs *doctorReferences) ([]string, error) {
	stored, err := secrets.List()
	if err != nil {
		return nil, fmt.Errorf("list stored secrets: %w", err)
	}
	seen := map[string]bool{}
	for _, name := range stored {
		seen[name] = true
	}
	for name := range refs.usage {
		seen[name] = true
	}
	// The Keychain backend lists names from a weft-maintained index; an item
	// stored by an older version may be missing from it. Probe the known
	// names directly so the doctor sees them.
	for _, name := range append(append([]string{}, knownHFSecretNames...), "vast", "vast-rental", "openrouter_api_key") {
		if _, ok := seen[name]; !ok {
			if _, err := secrets.Get(name); err == nil || !errors.Is(err, secrets.ErrNotFound) {
				seen[name] = true
			}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// probeCredential picks and runs the probe for one credential. Probe selection
// is name- and provenance-driven; there is no catch-all "looks like a token"
// guess.
func probeCredential(p probers, refs *doctorReferences, pairResults map[string]secretprobe.Outcome,
	name, value string) (string, string) {

	if outcome, ok := pairResults[name]; ok {
		return outcome.Status, outcome.Detail
	}

	isHFName := false
	for _, hfName := range knownHFSecretNames {
		if name == hfName {
			isHFName = true
		}
	}
	switch {
	case refs.envKey[name] == "__ambiguous__":
		return "unvalidated", "multiple credential roles reference this name; no provider probe is safe"
	case refs.llmRole[name] == "anthropic":
		return "unvalidated", "no read-only Anthropic probe exists; validating this key would spend tokens"
	case refs.llmRole[name] == "openrouter" && refs.envKey[name] != "" && refs.envKey[name] != "OPENROUTER_API_KEY" && refs.envKey[name] != "CLAUDE_OPENROUTER_API_KEY" && refs.envKey[name] != "CLAUDEM_OPENROUTER_API_KEY":
		return "unvalidated", "multiple provider roles reference this name; no provider probe is safe"
	case refs.llmRole[name] == "ambiguous":
		return "unvalidated", "multiple configured provider roles use this name; no provider probe is safe"
	case refs.llmRole[name] != "" && refs.llmRole[name] != "openrouter":
		return "unvalidated", "no supported read-only probe for the configured LLM provider"
	case refs.envKey[name] == "ANTHROPIC_API_KEY":
		return "unvalidated", "no read-only Anthropic probe exists; validating this key would spend tokens"
	case refs.envKey[name] == "TYPESAFE_API_KEY":
		return "unvalidated", "no read-only TypeSafe probe is implemented"
	case refs.envKey[name] == "SLACK_WEBHOOK":
		return "unvalidated", "a Slack probe would post a message; not attempted"
	case refs.llmRole[name] == "openrouter" || refs.envKey[name] == "OPENROUTER_API_KEY" || refs.envKey[name] == "CLAUDE_OPENROUTER_API_KEY" || refs.envKey[name] == "CLAUDEM_OPENROUTER_API_KEY":
		outcome := p.openrouter(value)
		return outcome.Status, outcome.Detail
	case isHFName || refs.envKey[name] == "HF_TOKEN" || refs.envKey[name] == "HUGGING_FACE_HUB_TOKEN":
		outcome := p.hf(value)
		return outcome.Status, outcome.Detail
	case name == "vast" || name == "vast-rental":
		outcome := p.vast(value)
		return outcome.Status, outcome.Detail
	case name == "openrouter_api_key":
		outcome := p.openrouter(value)
		return outcome.Status, outcome.Detail
	case isFlyEnvKey(refs.envKey[name]):
		outcome := p.fly(value)
		return outcome.Status, outcome.Detail
	default:
		return "unvalidated", "no supported read-only probe for this name"
	}
}

// isFlyEnvKey reports whether an env-file key names a Fly.io credential. Only
// those route to the flyctl probe; any other env-file secret reads as
// unvalidated rather than risking a misattributed auth failure.
func isFlyEnvKey(key string) bool {
	return strings.Contains(strings.ToUpper(key), "FLY")
}

// probeR2Pairs validates each referenced R2 key pair once against its own
// table's account and bucket, attributing the outcome to both names. Pair
// values are resolved here from the store; a name the store cannot serve is
// skipped (it is reported separately as missing) rather than probed with a
// reference string.
func probeR2Pairs(p probers, configRefs []secretmigrate.ConfigReference) map[string]secretprobe.Outcome {
	results := map[string]secretprobe.Outcome{}
	pairs, err := secretmigrate.R2CredentialPairs("")
	if err != nil {
		outcome := secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: redactDoctorText(err.Error())}
		for _, ref := range configRefs {
			results[ref.SecretName] = outcome
		}
		return results
	}
	ctx := context.Background()
	for _, pair := range pairs {
		accessValue, secretValue, err := resolveR2PairValues(pair)
		if err != nil {
			continue
		}
		outcome := p.r2Pair(ctx, r2.Config{
			AccountID:       pair.AccountID,
			Bucket:          pair.Bucket,
			AccessKeyID:     accessValue,
			SecretAccessKey: secretValue,
		})
		outcome.Detail = redactDoctorValue(redactDoctorValue(outcome.Detail, accessValue), secretValue)
		if pair.AccessKeyIDRef != "" {
			results[pair.AccessKeyIDRef] = outcome
		}
		if pair.SecretAccessKeyRef != "" {
			results[pair.SecretAccessKeyRef] = outcome
		}
	}
	return results
}

func resolveR2PairValues(pair secretmigrate.R2CredentialPair) (access, secret string, err error) {
	if pair.AccessKeyIDRef != "" {
		if access, err = secrets.Get(pair.AccessKeyIDRef); err != nil {
			return "", "", err
		}
	}
	if pair.SecretAccessKeyRef != "" {
		if secret, err = secrets.Get(pair.SecretAccessKeyRef); err != nil {
			return "", "", err
		}
	}
	return access, secret, nil
}

// annotateAliases marks the hf/hf_token alias pair and duplicate values.
// Aliases are never merged or deleted here.
func annotateAliases(byName map[string]doctorCredential) {
	hfStored := map[string]string{}
	for _, name := range knownHFSecretNames {
		if cred, ok := byName[name]; ok && cred.Stored {
			if value, err := secrets.Get(name); err == nil {
				hfStored[name] = value
			}
		}
	}
	if len(hfStored) == 2 {
		names := append([]string{}, knownHFSecretNames...)
		a, b := names[0], names[1]
		switch {
		case hfStored[a] == hfStored[b]:
			ca := byName[a]
			ca.Note = joinNotes(ca.Note, fmt.Sprintf("identical value to %q; likely a duplicate — confirm which token the Hub accepts before removing either", b))
			byName[a] = ca
			cb := byName[b]
			cb.Note = joinNotes(cb.Note, fmt.Sprintf("identical value to %q; likely a duplicate — confirm which token the Hub accepts before removing either", a))
			byName[b] = cb
		default:
			ca := byName[a]
			ca.Note = joinNotes(ca.Note, fmt.Sprintf("differs from %q; one of the two is stale — the Hub's verdict above says which", b))
			byName[a] = ca
			cb := byName[b]
			cb.Note = joinNotes(cb.Note, fmt.Sprintf("differs from %q; one of the two is stale — the Hub's verdict above says which", a))
			byName[b] = cb
		}
	}

	// A stored name nothing references that repeats a used credential's value
	// is almost certainly a leftover copy.
	usedValues := map[string]string{}
	for name, cred := range byName {
		if !cred.Used || !cred.Stored {
			continue
		}
		if value, err := secrets.Get(name); err == nil {
			usedValues[value] = name
		}
	}
	for name, cred := range byName {
		if !cred.Stored || cred.Used {
			continue
		}
		value, err := secrets.Get(name)
		if err != nil {
			continue
		}
		if usedName, ok := usedValues[value]; ok && usedName != name {
			cred.Note = joinNotes(cred.Note, fmt.Sprintf("same value as referenced secret %q; likely a leftover copy", usedName))
			byName[name] = cred
		}
	}
}

func printDoctorReport(cmd *cobra.Command, report doctorReport) {
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "secret store: %s (%s)\n", report.Backend, report.StorePath)
	fmt.Fprintf(out, "usage scan scope: %s\n", report.UsageScan)
	for _, note := range report.Notes {
		fmt.Fprintf(out, "note: %s\n", note)
	}
	if report.Credentials == nil {
		fmt.Fprintln(out, "no secrets stored and none referenced")
		return
	}
	fmt.Fprintln(out)
	fmt.Fprintln(out, "NAME                     STORED  USED   VALIDATION   DETAIL")
	for _, cred := range report.Credentials {
		stored := "no"
		if cred.Stored {
			stored = "yes"
		}
		used := "no"
		if cred.Used {
			used = "yes"
		}
		fmt.Fprintf(out, "%-24s %-7s %-6s %-12s %s\n",
			cred.Name, stored, used, cred.Validation, cred.Detail)
		for _, usage := range cred.Usage {
			fmt.Fprintf(out, "    used by: %s\n", usage)
		}
		if cred.Note != "" {
			fmt.Fprintf(out, "    note: %s\n", cred.Note)
		}
	}
}

// redactDoctorText scrubs credential-shaped text from provider messages
// before they reach the report.
func redactDoctorText(text string) string {
	return secrets.RedactText(text)
}

func redactDoctorValue(text, value string) string {
	if value != "" {
		text = strings.ReplaceAll(text, value, "[REDACTED]")
	}
	return redactDoctorText(text)
}

func joinNotes(existing, note string) string {
	if note == "" {
		return existing
	}
	if existing == "" {
		return note
	}
	return existing + "; " + note
}

var jobEnvSecretRefPattern = regexp.MustCompile(`secret:([A-Za-z0-9_.\-]+)`)

// scanJobEnvSecretRefs counts secret:NAME references in the env of the most
// recent jobs. Failures are returned so the report can narrow its claimed
// scan scope honestly.
func scanJobEnvSecretRefs() (map[string]int, error) {
	database, err := db.OpenReadOnlyForReading()
	if err != nil {
		return nil, err
	}
	defer database.Close()
	rows, err := database.Query(
		`SELECT env_vars FROM jobs WHERE env_vars LIKE '%secret:%' ORDER BY id DESC LIMIT 500`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var envVars sql.NullString
		if err := rows.Scan(&envVars); err != nil {
			return nil, err
		}
		if !envVars.Valid || envVars.String == "" {
			continue
		}
		seen := map[string]bool{}
		for _, match := range jobEnvSecretRefPattern.FindAllStringSubmatch(envVars.String, -1) {
			name := match[1]
			if !seen[name] {
				seen[name] = true
				counts[name]++
			}
		}
	}
	return counts, rows.Err()
}

func init() {
	secretCmd.AddCommand(secretDoctorCmd)
	secretDoctorCmd.Flags().BoolVar(&secretDoctorJSON, "json", false,
		"Print the report as versioned JSON")
}
