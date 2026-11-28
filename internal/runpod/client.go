package runpod

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os/exec"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// ErrPerPodStartupUnsupported is returned when a per-pod startup command is
// specified without a template.
var ErrPerPodStartupUnsupported = errors.New("runpod pods do not support per-pod startup commands")

// cliTimeout bounds short provider HTTP operations.
const cliTimeout = 30 * time.Second

// CloudClient implements cloud.Client using the direct RunPod API.
type CloudClient struct {
	runLocalCommand func(context.Context, string) ([]byte, error)
	cloudType       string
}

var _ cloud.Client = (*CloudClient)(nil)

// officialRunpodUbuntuTemplateID is RunPod's built-in Ubuntu template that
// reliably provisions the same base image with SSH wiring.
const officialRunpodUbuntuTemplateID = "runpod-ubuntu-2204"

// NewCloudClient creates a direct API CloudClient.
func NewCloudClient() *CloudClient {
	return NewCloudClientWithCloudType(cloud.DefaultRunpodCloudType)
}

// NewCloudClientWithCloudType creates a CloudClient that searches and creates
// RunPod pods in the requested cloud class.
func NewCloudClientWithCloudType(cloudType string) *CloudClient {
	normalized, err := cloud.NormalizeRunpodCloudType(cloudType)
	if err != nil {
		normalized = cloud.DefaultRunpodCloudType
	}
	return &CloudClient{
		cloudType: normalized,
		runLocalCommand: func(ctx context.Context, command string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, "/bin/sh", "-lc", command)
			return cmd.CombinedOutput()
		},
	}
}

func (c *CloudClient) Provider() cloud.Provider {
	return cloud.ProviderRunpod
}

func (c *CloudClient) Available() error {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()

	return c.checkAuth(ctx)
}

func (c *CloudClient) SearchOffers(constraints cloud.OfferConstraints) ([]cloud.Offer, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()

	cloudType, err := c.resolveCloudType(constraints.RunpodCloudType)
	if err != nil {
		return nil, err
	}
	constraints.RunpodCloudType = cloudType

	gpuTypes, err := fetchCatalogGPUs(ctx, cloudType, constraints.NumGPUs, constraints.MinCUDAVersion)
	if err != nil {
		return nil, fmt.Errorf("search offers: %w", err)
	}
	offers, err := offersFromCatalog(gpuTypes, constraints)
	if err != nil {
		return nil, err
	}
	return offers, nil
}

// CheckAPIKey validates the account key without assuming v2 exposes a balance.
func (c *CloudClient) CheckAPIKey() error {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()
	return c.checkAuth(ctx)
}

func (c *CloudClient) CreateInstance(offerID string, opts cloud.CreateOpts) (*cloud.Instance, error) {
	// Pod create can take longer than cliTimeout when runpod's API is slow;
	// give it 2 minutes rather than 30 seconds.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if opts.RunpodCloudType == "" {
		opts.RunpodCloudType = c.cloudType
	}
	body, err := buildCreatePodBody(offerID, opts)
	if err != nil {
		return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: err}
	}
	if opts.RegistryAuth != nil && opts.RunpodRegistryID == "" {
		id, err := ensureRegistryAuth(ctx, opts.RegistryAuth)
		if err != nil {
			return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("runpod registry auth: %w", err)}
		}
		body.Registry = id
	}
	if opts.SSHPublicKeyFile != "" {
		if err := ensureSSHKeyV2(ctx, opts.SSHPublicKeyFile); err != nil {
			return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("runpod ssh key: %w", err)}
		}
	}
	var pod struct {
		ID string `json:"id"`
	}
	err = v2Request(ctx, "POST", "pods", body, &pod)
	if err != nil {
		var problem *v2Problem
		// POST /v2/pods documents 402 as insufficient balance. Do not
		// classify other failures by guessing from their human-readable detail.
		if errors.As(err, &problem) && problem.Status == http.StatusPaymentRequired {
			return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("%w: %v", cloud.ErrAccountCreditExhausted, err)}
		}
		if errors.As(err, &problem) && problem.Status >= 400 && problem.Status < 500 && problem.Status != http.StatusRequestTimeout {
			// The versioned API answered the create request itself with a typed
			// RFC 9457 problem document: the POST was refused synchronously and
			// no pod id was returned, so no allocation exists. A 408 remains
			// ambiguous because the server may still have processed the request,
			// so it keeps the unknown disposition. Keep the offer-unavailable
			// retry sentinel when the provider text matches, and preserve the
			// distinction from post-create conflicts, which never produce a
			// create-POST problem envelope.
			if isOfferUnavailableError(err) {
				return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("%w: %v", cloud.ErrOfferUnavailable, err)}
			}
			return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("create pod: %w", err)}
		}
		if isOfferUnavailableError(err) {
			return nil, fmt.Errorf("%w: %v", cloud.ErrOfferUnavailable, err)
		}
		return nil, fmt.Errorf("create pod: %w", err)
	}
	if pod.ID == "" {
		return nil, fmt.Errorf("create pod: response missing id")
	}
	return &cloud.Instance{
		ProviderID: pod.ID,
		Provider:   cloud.ProviderRunpod,
		Status:     cloud.ProviderStatusCreating,
	}, nil
}

func (c *CloudClient) resolveCloudType(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return cloud.NormalizeRunpodCloudType(override)
	}
	if strings.TrimSpace(c.cloudType) != "" {
		return cloud.NormalizeRunpodCloudType(c.cloudType)
	}
	return cloud.DefaultRunpodCloudType, nil
}

func (c *CloudClient) CreateInstanceWithProgress(offerID string, opts cloud.CreateOpts, progress cloud.ProgressFunc) (*cloud.Instance, error) {
	if progress == nil {
		progress = func(string) {}
	}
	progress("runpod: submitting pod create request")
	inst, err := c.CreateInstance(offerID, opts)
	if err != nil {
		progress("runpod: pod create request failed")
		return nil, err
	}
	progress("runpod: pod create request accepted")
	return inst, nil
}

func podToInstance(pod Pod) cloud.Instance {
	return cloud.Instance{
		ProviderID:  pod.ID,
		Provider:    cloud.ProviderRunpod,
		Status:      strings.ToLower(pod.Status),
		SSHHost:     pod.SSHHost,
		SSHPort:     pod.SSHPort,
		CostPerHour: pod.CostPerHour,
		Label:       pod.Name,
		DataCenter:  pod.DataCenter,
		MachineID:   pod.MachineID,
	}
}

func (c *CloudClient) ListAllInstances() ([]cloud.Instance, error) {
	// RunPod's pod list API is eventually consistent: newly created pods can
	// take 1+ minute to appear. If the reconciler treats absence-from-batch
	// as "instance gone", it will prematurely declare new pods dead. Return
	// (nil, nil) to signal batch unsupported — the reconciler falls back to
	// per-instance ShowInstance calls which are consistent.
	return nil, nil
}

// ListInstancesForCleanup returns the current RunPod pod inventory for
// commands that only act on terminal database launches. Cleanup does not use
// absence from this list to classify active launches, so it can safely use the
// faster batch API that reconciliation avoids.
func (c *CloudClient) ListInstancesForCleanup() ([]cloud.Instance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()
	// A partial inventory is never proof of absence. v2Pages discards every
	// collected page if any subsequent page or cursor fails.
	rows, err := v2Pages(ctx, "pods", "pods")
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	result := make([]cloud.Instance, 0, len(rows))
	for _, row := range rows {
		pod := podFromV2(row)
		if strings.TrimSpace(pod.ID) == "" {
			return nil, fmt.Errorf("list pods: response row missing id")
		}
		result = append(result, podToInstance(pod))
	}
	return result, nil
}

func (c *CloudClient) ShowInstance(instanceID string) (*cloud.Instance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()

	pod, err := fetchPodDetailFunc(ctx, instanceID)
	if err != nil {
		return nil, fmt.Errorf("get pod %s: %w", instanceID, err)
	}
	inst := podToInstance(*pod)
	slog.Debug("runpod ShowInstance ok", "id", instanceID, "status", inst.Status, "providerID", inst.ProviderID)
	return &inst, nil
}

func (c *CloudClient) WaitReady(instanceID string, timeout time.Duration) (*cloud.Instance, error) {
	return c.waitReady(instanceID, timeout, 5*time.Second)
}

func (c *CloudClient) waitReady(instanceID string, timeout, poll time.Duration) (*cloud.Instance, error) {
	deadline := time.Now().Add(timeout)

	seen := false
	for time.Now().Before(deadline) {
		inst, err := c.ShowInstance(instanceID)
		if err != nil {
			if seen && errors.Is(err, cloud.ErrInstanceNotFound) {
				return nil, err
			}
			time.Sleep(poll)
			continue
		}
		seen = true
		if inst.Status == cloud.ProviderStatusRunning {
			return inst, nil
		}
		if inst.Status == cloud.ProviderStatusExited || inst.Status == cloud.ProviderStatusError || inst.Status == cloud.ProviderStatusTerminated {
			return inst, fmt.Errorf("pod %s entered state %q", instanceID, inst.Status)
		}
		time.Sleep(poll)
	}
	return nil, fmt.Errorf("pod %s not ready after %v", instanceID, timeout)
}

func (c *CloudClient) DestroyInstance(instanceID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()

	err := v2Request(ctx, "DELETE", v2ResourcePath("pods", instanceID), nil, nil)
	var problem *v2Problem
	if errors.As(err, &problem) && problem.Status == 404 {
		return fmt.Errorf("%w: pod %s", cloud.ErrInstanceNotFound, instanceID)
	}
	if err != nil {
		return fmt.Errorf("remove pod %s: %w", instanceID, err)
	}
	return nil
}

func (c *CloudClient) CopyBetweenInstances(_, _ string, _, _ string) error {
	return fmt.Errorf("RunPod does not support inter-instance copy")
}

func (c *CloudClient) SelfDestructCmd(providerInstanceID, _ string) string {
	return `curl --fail --show-error --silent -X DELETE -H "Authorization: Bearer ${RUNPOD_API_KEY:-}" "https://api.runpod.io/v2/pods/${RUNPOD_POD_ID:-` + providerInstanceID + `}"`
}

func (c *CloudClient) checkAuth(ctx context.Context) error {
	var keys struct {
		Keys []string `json:"keys"`
	}
	if err := v2Request(ctx, "GET", "account/ssh-keys", nil, &keys); err != nil {
		return fmt.Errorf("runpod API key check failed: %w", err)
	}
	if keys.Keys == nil {
		return fmt.Errorf("runpod API key check: missing keys")
	}
	return nil
}

func (c *CloudClient) listTemplates(ctx context.Context) ([]*TemplateInfo, error) {
	items, err := v2Pages(ctx, "templates", "templates")
	if err != nil {
		return nil, fmt.Errorf("list templates: %w", err)
	}
	templates := make([]*TemplateInfo, 0, len(items))
	for _, item := range items {
		tmpl := templateInfoFromMap(item)
		if tmpl.ID == "" {
			return nil, fmt.Errorf("list templates: response row missing id")
		}
		templates = append(templates, tmpl)
	}
	return templates, nil
}

func (c *CloudClient) getTemplate(ctx context.Context, id string) (*TemplateInfo, error) {
	var obj map[string]any
	err := v2Request(ctx, "GET", v2ResourcePath("templates", id), nil, &obj)
	var problem *v2Problem
	if errors.As(err, &problem) && problem.Status == 404 {
		return nil, fmt.Errorf("%w: %s", ErrTemplateNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("get template %s: %w", id, err)
	}
	tmpl := templateInfoFromMap(obj)
	if tmpl == nil || tmpl.ID == "" {
		return nil, fmt.Errorf("get template %s: response missing id", id)
	}
	return tmpl, nil
}

func (c *CloudClient) createTemplate(ctx context.Context, spec BootstrapTemplateSpec) (*TemplateInfo, error) {
	// v2 ContainerConfig.cmd is an argv array, not the CLI's comma-separated flag.
	if !strings.HasPrefix(spec.StartCommand, "bash -lc ") || strings.TrimSpace(strings.TrimPrefix(spec.StartCommand, "bash -lc ")) == "" {
		return nil, fmt.Errorf("create template: expected bash -lc startup command")
	}
	body := struct {
		Name         string   `json:"name"`
		Image        string   `json:"image"`
		Cmd          []string `json:"cmd"`
		Ports        []string `json:"ports"`
		StartSSH     bool     `json:"startSsh"`
		StartJupyter bool     `json:"startJupyter"`
	}{spec.Name, spec.Image, []string{"bash", "-lc", strings.TrimPrefix(spec.StartCommand, "bash -lc ")}, []string{"22/tcp"}, true, false}
	var obj map[string]any
	if err := v2Request(ctx, "POST", "templates", body, &obj); err != nil {
		return nil, fmt.Errorf("create template: %w", err)
	}
	tmpl := templateInfoFromMap(obj)
	if tmpl == nil || tmpl.ID == "" {
		return nil, fmt.Errorf("create template: response missing id")
	}
	return tmpl, nil
}

func parseCreatedResourceID(out []byte) (string, error) {
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" || trimmed == "null" {
		return "", fmt.Errorf("create command returned empty output")
	}
	if obj, err := decodeJSONObject(out); err == nil && obj != nil {
		if id := firstString(obj, "id", "templateId", "podId"); id != "" {
			return id, nil
		}
	}
	trimmed = strings.Trim(trimmed, "\"")
	if trimmed != "" && !strings.HasPrefix(trimmed, "{") && !strings.HasPrefix(trimmed, "[") {
		return trimmed, nil
	}
	return "", fmt.Errorf("could not parse resource ID from output: %s", strings.TrimSpace(string(out)))
}

func parseCreatedPodID(out []byte) (string, error) {
	return parseCreatedResourceID(out)
}

// BootstrapFromR2 waits for RunPod SSH readiness and executes the uploaded
// bootstrap script from R2 on the pod.
func (c *CloudClient) BootstrapFromR2(ctx context.Context, podID, bucket, bootstrapKey string) error {
	return c.BootstrapFromR2WithProgress(ctx, podID, bucket, bootstrapKey, nil)
}

// ProbeDriverVersion waits for RunPod SSH readiness and queries the pod's
// NVIDIA driver version before we spend time staging workloads onto it.
func (c *CloudClient) ProbeDriverVersion(ctx context.Context, podID string) (string, error) {
	if strings.TrimSpace(podID) == "" {
		return "", fmt.Errorf("pod ID is required")
	}
	sshCmd, err := c.waitForSSHCommand(ctx, podID)
	if err != nil {
		return "", err
	}
	sshCmd = injectNonInteractiveSSHOptions(sshCmd)
	remoteCmd := `nvidia-smi --query-gpu=driver_version --format=csv,noheader`
	wrapped := fmt.Sprintf("%s %s", sshCmd, shellQuoteSingle(remoteCmd))
	out, runErr := c.runLocalCommand(ctx, wrapped)
	if runErr != nil {
		return string(out), fmt.Errorf("probe driver over SSH for pod %s: %w: %s", podID, runErr, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// BootstrapFromR2WithProgress is BootstrapFromR2 with phase callbacks for UIs
// that need to distinguish SSH readiness from the remote bootstrap command.
func (c *CloudClient) BootstrapFromR2WithProgress(ctx context.Context, podID, bucket, bootstrapKey string, progress cloud.ProgressFunc) error {
	return c.BootstrapFromR2WithEnv(ctx, podID, bucket, bootstrapKey, nil, progress)
}

// BootstrapFromR2WithEnv is BootstrapFromR2WithProgress with extra
// environment variables exported for the remote bootstrap command. The SSH
// session does not reliably inherit the pod's provider-injected environment,
// so launch-time configuration the bootstrap needs (e.g. the startup trace
// destination) is supplied explicitly. Values are single-quote escaped; keys
// must be valid shell variable names.
func (c *CloudClient) BootstrapFromR2WithEnv(ctx context.Context, podID, bucket, bootstrapKey string, env map[string]string, progress cloud.ProgressFunc) error {
	if progress == nil {
		progress = func(string) {}
	}
	if strings.TrimSpace(podID) == "" {
		return fmt.Errorf("pod ID is required")
	}
	if strings.TrimSpace(bucket) == "" {
		return fmt.Errorf("R2 bucket is required")
	}
	if strings.TrimSpace(bootstrapKey) == "" {
		return fmt.Errorf("bootstrap key is required")
	}
	var envPrefix strings.Builder
	if env != nil {
		fmt.Fprintf(&envPrefix, "export RUNPOD_POD_ID='%s'; ", shellEscapeSingle(podID))
	}
	for _, k := range sortedEnvKeys(env) {
		if !validShellEnvName(k) {
			return fmt.Errorf("invalid bootstrap env name %q", k)
		}
		fmt.Fprintf(&envPrefix, "export %s='%s'; ", k, shellEscapeSingle(env[k]))
	}
	progress("waiting for SSH")
	sshCmd, err := c.waitForSSHCommand(ctx, podID)
	if err != nil {
		return err
	}
	progress("SSH ready")
	sshCmd = injectNonInteractiveSSHOptions(sshCmd)
	remoteCmd := fmt.Sprintf(`set -euo pipefail; %srclone cat 'r2:%s/%s' > /tmp/bootstrap.sh && bash /tmp/bootstrap.sh`, envPrefix.String(), shellEscapeSingle(bucket), shellEscapeSingle(bootstrapKey))
	if env != nil {
		remoteCmd = fmt.Sprintf(`set -euo pipefail; %s%s
_weft_trace_init
if _weft_trace_run bootstrap-fetch - rclone cat 'r2:%s/%s' > /tmp/bootstrap.sh; then
  bash /tmp/bootstrap.sh
else
  rc=$?
  _weft_trace_flush terminal
  exit "$rc"
fi`, envPrefix.String(), cloud.StartupTraceShellHelpers(), shellEscapeSingle(bucket), shellEscapeSingle(bootstrapKey))
	}
	wrapped := fmt.Sprintf("%s %s", sshCmd, shellQuoteSingle(remoteCmd))
	progress("running bootstrap script")
	out, runErr := c.runLocalCommand(ctx, wrapped)
	if runErr != nil {
		return fmt.Errorf("run bootstrap over SSH for pod %s: %w: %s", podID, runErr, strings.TrimSpace(string(out)))
	}
	progress("bootstrap script finished")
	return nil
}

// sortedEnvKeys returns the env keys in sorted order so the generated
// remote command is deterministic.
func sortedEnvKeys(env map[string]string) []string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// validShellEnvName reports whether k is a valid shell variable name.
func validShellEnvName(k string) bool {
	if k == "" {
		return false
	}
	for i, r := range k {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_':
		case r >= '0' && r <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

func (c *CloudClient) waitForSSHCommand(ctx context.Context, podID string) (string, error) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	var lastErr error
	for {
		if ctx.Err() != nil {
			return "", waitForSSHCommandTimeoutErr(podID, lastErr, ctx)
		}
		cmd, err := c.fetchSSHCommand(ctx, podID)
		if err == nil {
			return cmd, nil
		}
		if ctx.Err() != nil {
			return "", waitForSSHCommandTimeoutErr(podID, err, ctx)
		}
		if !isPodNotReadyError(err) {
			return "", err
		}
		lastErr = err
		// Prefer ctx cancellation over ticker wakeups when both are ready.
		select {
		case <-ctx.Done():
			return "", waitForSSHCommandTimeoutErr(podID, lastErr, ctx)
		default:
		}
		select {
		case <-ctx.Done():
			return "", waitForSSHCommandTimeoutErr(podID, lastErr, ctx)
		case <-ticker.C:
		}
	}
}

func waitForSSHCommandTimeoutErr(podID string, lastErr error, ctx context.Context) error {
	if lastErr != nil {
		return fmt.Errorf("wait for runpod ssh readiness for pod %s: %w", podID, lastErr)
	}
	if ctx != nil && ctx.Err() != nil {
		return fmt.Errorf("wait for runpod ssh readiness for pod %s: %w", podID, ctx.Err())
	}
	return fmt.Errorf("wait for runpod ssh readiness for pod %s: timed out", podID)
}

func (c *CloudClient) fetchSSHCommand(ctx context.Context, podID string) (string, error) {
	var pod struct {
		SSH struct {
			Direct *struct {
				Command string `json:"command"`
			} `json:"direct"`
		} `json:"ssh"`
	}
	if err := v2Request(ctx, "GET", v2ResourcePath("pods", podID), nil, &pod); err != nil {
		return "", fmt.Errorf("fetch RunPod SSH command for pod %s: %w", podID, err)
	}
	// The proxy only supports interactive shells; bootstrap, driver probes,
	// and file transfers require the direct 22/tcp connection.
	if pod.SSH.Direct == nil || strings.TrimSpace(pod.SSH.Direct.Command) == "" {
		return "", fmt.Errorf("pod not ready: direct SSH unavailable")
	}
	return pod.SSH.Direct.Command, nil
}

// injectNonInteractiveSSHOptions inserts options after the leading "ssh" token
// that disable interactive host-key prompts, password fallbacks, and agent key
// enumeration. Without the noninteractive options, ssh opens /dev/tty directly
// when run from a TUI, corrupting the display and blocking on input that never
// arrives. Without IdentitiesOnly, users with many local keys can exhaust the
// server's authentication attempts before ssh reaches RunPod's generated key.
func injectNonInteractiveSSHOptions(sshCmd string) string {
	trimmed := strings.TrimSpace(sshCmd)
	if !strings.HasPrefix(trimmed, "ssh ") && trimmed != "ssh" {
		return sshCmd
	}
	rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "ssh"))
	opts := []string{
		"-F /dev/null",
		"-o BatchMode=yes",
		"-o StrictHostKeyChecking=no",
		"-o UserKnownHostsFile=/dev/null",
		"-o LogLevel=ERROR",
		"-o IdentitiesOnly=yes",
		"-o IdentityAgent=none",
	}
	missing := make([]string, 0, len(opts))
	for _, opt := range opts {
		if strings.HasPrefix(opt, "-o ") {
			name := sshOptionName(strings.TrimPrefix(strings.TrimSpace(strings.TrimPrefix(opt, "-o ")), "-o"))
			if hasSSHOption(rest, name) {
				continue
			}
		} else if opt == "-F /dev/null" {
			if hasSSHConfigFile(rest) {
				continue
			}
		}
		missing = append(missing, opt)
	}
	if identity := cloud.SSHIdentityFile(); identity != "" {
		rest = removeSSHIdentityFiles(rest)
		rest = strings.TrimSpace("-i " + shellQuoteSingle(identity) + " " + rest)
	}
	rest = strings.TrimSpace(strings.Join(append(missing, rest), " "))
	if rest == "" {
		return "ssh"
	}
	return "ssh " + rest
}

func hasSSHConfigFile(sshArgs string) bool {
	fields := strings.Fields(sshArgs)
	for i, field := range fields {
		if field == "-F" && i+1 < len(fields) {
			return true
		}
		if strings.HasPrefix(field, "-F") && len(field) > len("-F") {
			return true
		}
	}
	return false
}

func hasSSHOption(sshArgs, optionName string) bool {
	if strings.TrimSpace(sshArgs) == "" {
		return false
	}
	optionName = strings.ToLower(strings.TrimSpace(optionName))
	fields := strings.Fields(sshArgs)
	for i := 0; i < len(fields); i++ {
		field := fields[i]
		if field == "-o" && i+1 < len(fields) {
			if sshOptionName(fields[i+1]) == optionName {
				return true
			}
			i++
			continue
		}
		if strings.HasPrefix(field, "-o") && len(field) > len("-o") {
			if sshOptionName(strings.TrimPrefix(field, "-o")) == optionName {
				return true
			}
		}
	}
	return false
}

func hasSSHIdentityFile(sshArgs string) bool {
	fields := strings.Fields(sshArgs)
	for i, field := range fields {
		if field == "-i" && i+1 < len(fields) {
			return true
		}
		if strings.HasPrefix(field, "-i") && len(field) > len("-i") {
			return true
		}
		if field == "-o" && i+1 < len(fields) && sshOptionName(fields[i+1]) == "identityfile" {
			return true
		}
		if strings.HasPrefix(field, "-o") && sshOptionName(strings.TrimPrefix(field, "-o")) == "identityfile" {
			return true
		}
	}
	return false
}

func removeSSHIdentityFiles(sshArgs string) string {
	fields := strings.Fields(sshArgs)
	if len(fields) == 0 {
		return ""
	}
	out := make([]string, 0, len(fields))
	for i := 0; i < len(fields); i++ {
		field := fields[i]
		if field == "-i" || field == "-o" && i+1 < len(fields) && sshOptionName(fields[i+1]) == "identityfile" {
			i++
			continue
		}
		if strings.HasPrefix(field, "-i") && len(field) > len("-i") {
			continue
		}
		if strings.HasPrefix(field, "-o") && sshOptionName(strings.TrimPrefix(field, "-o")) == "identityfile" {
			continue
		}
		out = append(out, field)
	}
	return strings.Join(out, " ")
}

func sshOptionName(opt string) string {
	opt = strings.TrimSpace(opt)
	if before, _, ok := strings.Cut(opt, "="); ok {
		opt = before
	}
	return strings.ToLower(strings.TrimSpace(opt))
}

func isPodNotReadyError(err error) bool {
	if err == nil {
		return false
	}
	var problem *v2Problem
	if errors.As(err, &problem) && (problem.Status == 502 || problem.Status == 503 || problem.Status == 504) {
		return true
	}
	msg := strings.ToLower(err.Error())
	// Treat transient network errors as "not ready" so we keep polling.
	if strings.Contains(msg, "i/o timeout") || strings.Contains(msg, "client.timeout exceeded") || strings.Contains(msg, "tls handshake") || strings.Contains(msg, "no such host") || strings.Contains(msg, "connection reset") || strings.Contains(msg, "eof") || strings.Contains(msg, "server closed") || strings.Contains(msg, "502 bad gateway") || strings.Contains(msg, "503 service unavailable") {
		return true
	}
	return strings.Contains(msg, "not ready") || strings.Contains(msg, "pod not ready")
}

func shellQuoteSingle(s string) string {
	return "'" + shellEscapeSingle(s) + "'"
}

// shellEscapeSingle returns s with every single quote replaced by the
// bash-compatible sequence '\”, suitable for placing inside an already
// single-quoted shell word. It does not add the surrounding quotes.
func shellEscapeSingle(s string) string {
	return strings.ReplaceAll(s, "'", `'\''`)
}

func parsePods(data []byte) ([]Pod, error) {
	if trimmed := strings.TrimSpace(string(data)); trimmed == "" || trimmed == "null" {
		return nil, fmt.Errorf("pod list response is empty")
	}
	rows, err := decodeJSONArray(data)
	if err != nil {
		return nil, err
	}
	pods := make([]Pod, 0, len(rows))
	for _, row := range rows {
		pod := podFromMap(row)
		if strings.TrimSpace(pod.ID) == "" {
			return nil, fmt.Errorf("pod response row missing id")
		}
		pods = append(pods, pod)
	}
	return pods, nil
}

func parsePod(data []byte) (*Pod, error) {
	obj, err := decodeJSONObject(data)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("pod response is null")
	}
	pod := podFromMap(obj)
	if strings.TrimSpace(pod.ID) == "" {
		return nil, fmt.Errorf("pod response missing id")
	}
	return &pod, nil
}

func podFromMap(row map[string]any) Pod {
	machineID, dataCenter := podMachineMetadata(row)
	return Pod{
		ID:          firstString(row, "id", "podId"),
		Name:        firstString(row, "name"),
		Status:      firstString(row, "status", "desiredStatus"),
		GPUType:     firstString(row, "gpuType", "gpuName"),
		GPUCount:    firstInt(row, "gpuCount"),
		CostPerHour: firstFloat(row, "costPerHr", "price"),
		SSHHost:     firstString(row, "sshHost", "ipAddress", "publicIp"),
		SSHPort:     firstInt(row, "sshPort", "port"),
		DataCenter:  dataCenter,
		MachineID:   machineID,
	}
}

func mergePodProviderMetadata(pod *Pod, detail *Pod) {
	if pod == nil || detail == nil {
		return
	}
	if pod.MachineID == "" {
		pod.MachineID = detail.MachineID
	}
	if pod.DataCenter == "" {
		pod.DataCenter = detail.DataCenter
	}
}

func podMachineMetadata(row map[string]any) (machineID, dataCenter string) {
	machineID = firstString(row, "machineId", "machineID", "machine_id")
	dataCenter = firstString(row, "dataCenterId", "dataCenter", "data_center_id", "data_center", "region")
	if machine, ok := nestedStringMap(row, "machine"); ok {
		if machineID == "" {
			machineID = firstString(machine, "id", "machineId", "machineID", "machine_id")
		}
		if dataCenter == "" {
			dataCenter = firstString(machine, "dataCenterId", "dataCenter", "data_center_id", "data_center", "region")
		}
		if dataCenter == "" {
			if dc, ok := nestedStringMap(machine, "dataCenter"); ok {
				dataCenter = firstString(dc, "id", "name", "region")
			}
		}
	}
	if dataCenter == "" {
		if dc, ok := nestedStringMap(row, "dataCenter"); ok {
			dataCenter = firstString(dc, "id", "name", "region")
		}
	}
	return machineID, dataCenter
}

func nestedStringMap(row map[string]any, key string) (map[string]any, bool) {
	value, ok := row[key]
	if !ok || value == nil {
		return nil, false
	}
	nested, ok := value.(map[string]any)
	return nested, ok
}

func templateInfoFromMap(row map[string]any) *TemplateInfo {
	if row == nil {
		return nil
	}
	cmd := firstString(row, "args")
	if argv, ok := row["cmd"].([]any); ok && len(argv) == 3 && argv[0] == "bash" && argv[1] == "-lc" {
		if script, ok := argv[2].(string); ok {
			cmd = "bash -lc " + script
		}
	}
	return &TemplateInfo{
		ID:             firstString(row, "id"),
		Name:           firstString(row, "name"),
		Image:          firstString(row, "image"),
		DockerStartCmd: cmd,
	}
}

func jsonMarshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// RunPod publishes no reliability score. It does distinguish Secure Cloud —
// vetted datacenter partners — from Community Cloud, where capacity comes from
// peer hosts, and that distinction is the closest signal it offers.
//
// These map that binary onto the 0-1 scale weft's constraints are expressed
// in, so a `--reliability` floor means something on RunPod instead of being
// silently unmet. The values are a deliberate approximation, not a measurement:
// they are chosen so the common Vast.ai default (0.95) selects Secure Cloud
// while a relaxed floor admits Community. Weft's survival model measures actual
// outcomes per provider and should be preferred for anything quantitative.
const (
	SecureCloudReliability    = 0.99
	CommunityCloudReliability = 0.90
)
