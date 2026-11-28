package vastai

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/secrets"
)

// CloudClient adapts the Vast.ai VastaiClient to the cloud.Client interface.
type CloudClient struct {
	inner VastaiClient
}

var _ cloud.Client = (*CloudClient)(nil)
var _ cloud.BillingClient = (*CloudClient)(nil)

// NewCloudClient wraps a VastaiClient as a cloud.Client.
func NewCloudClient(inner VastaiClient) *CloudClient {
	return &CloudClient{inner: inner}
}

func (c *CloudClient) Provider() cloud.Provider {
	return cloud.ProviderVastai
}

func (c *CloudClient) Available() error {
	return c.inner.Available()
}

func (c *CloudClient) SearchOffers(constraints cloud.OfferConstraints) ([]cloud.Offer, error) {
	vc := OfferConstraints{
		GPUClass:             constraints.GPUClass,
		MinGPUMemGB:          constraints.MinGPUMemGB,
		MaxGPUMemGB:          constraints.MaxGPUMemGB,
		MinDiskGB:            constraints.MinDiskGB,
		MinReliability:       constraints.MinReliability,
		MinDriverVersion:     constraints.MinDriverVersion,
		MinCUDAVersion:       constraints.MinCUDAVersion,
		NumGPUs:              constraints.NumGPUs,
		ExcludeGeos:          constraints.ExcludeGeos,
		MinCPUCoresEffective: constraints.MinCPUCoresEffective,
		MinHostRAMGB:         constraints.MinHostRAMGB,
		InstanceType:         constraints.InstanceType,
	}
	offers, err := c.inner.SearchOffers(vc)
	if err != nil {
		return nil, err
	}
	result := make([]cloud.Offer, len(offers))
	for i, o := range offers {
		result[i] = offerToCloud(o)
	}
	return result, nil
}

func (c *CloudClient) CreateInstance(offerID string, opts cloud.CreateOpts) (*cloud.Instance, error) {
	id, err := strconv.Atoi(offerID)
	if err != nil {
		return nil, fmt.Errorf("parse vastai offer ID %q: %w", offerID, err)
	}
	vopts := CreateOpts{
		Image:         opts.Image,
		DiskGB:        opts.DiskGB,
		SSHEnabled:    opts.SSHEnabled,
		OnStartCmd:    opts.OnStartCmd,
		EnvVars:       opts.EnvVars,
		CapAdd:        opts.CapAdd,
		Label:         opts.Label,
		InstanceType:  opts.InstanceType,
		MaxBidPrice:   opts.MaxBidPrice,
		RegistryAuth:  opts.RegistryAuth,
		PublicKeyFile: opts.SSHPublicKeyFile,
	}
	inst, err := c.inner.CreateInstance(id, vopts)
	if inst != nil {
		return instanceToCloud(inst), err
	}
	return nil, err
}

func (c *CloudClient) CreateInstanceWithProgress(offerID string, opts cloud.CreateOpts, progress cloud.ProgressFunc) (*cloud.Instance, error) {
	if progress == nil {
		progress = func(string) {}
	}
	progress("vastai: submitting create request")
	inst, err := c.CreateInstance(offerID, opts)
	if err != nil {
		progress("vastai: create request failed")
		return inst, err
	}
	progress("vastai: create request accepted")
	return inst, nil
}

func (c *CloudClient) GetInstanceBilling(ctx context.Context, providerIDs []string, since time.Time) (map[string]cloud.InstanceBilling, error) {
	client, ok := c.inner.(cloud.BillingClient)
	if !ok {
		return nil, errors.New("vastai billing is unsupported by the configured client")
	}
	return client.GetInstanceBilling(ctx, providerIDs, since)
}

func (c *CloudClient) ListAllInstances() ([]cloud.Instance, error) {
	instances, err := c.inner.ListAllInstances()
	if err != nil {
		return nil, err
	}
	result := make([]cloud.Instance, len(instances))
	for i, inst := range instances {
		result[i] = *instanceToCloud(&inst)
	}
	return result, nil
}

func (c *CloudClient) ShowInstance(instanceID string) (*cloud.Instance, error) {
	id, err := strconv.Atoi(instanceID)
	if err != nil {
		return nil, fmt.Errorf("parse vastai instance ID %q: %w", instanceID, err)
	}
	inst, err := c.inner.ShowInstance(id)
	if err != nil {
		return nil, err
	}
	return instanceToCloud(inst), nil
}

func (c *CloudClient) WaitReady(instanceID string, timeout time.Duration) (*cloud.Instance, error) {
	id, err := strconv.Atoi(instanceID)
	if err != nil {
		return nil, fmt.Errorf("parse vastai instance ID %q: %w", instanceID, err)
	}
	inst, err := c.inner.WaitReady(id, timeout)
	if err != nil {
		return nil, err
	}
	return instanceToCloud(inst), nil
}

func (c *CloudClient) DestroyInstance(instanceID string) error {
	id, err := strconv.Atoi(instanceID)
	if err != nil {
		return fmt.Errorf("parse vastai instance ID %q: %w", instanceID, err)
	}
	return c.inner.DestroyInstance(id)
}

func (c *CloudClient) ChangeBid(instanceID string, pricePerHour float64) error {
	id, err := strconv.Atoi(instanceID)
	if err != nil {
		return fmt.Errorf("parse vastai instance ID %q: %w", instanceID, err)
	}
	return c.inner.ChangeBid(id, pricePerHour)
}

func (c *CloudClient) CopyBetweenInstances(srcInstanceID, srcPath, dstInstanceID, dstPath string) error {
	srcID, err := strconv.Atoi(srcInstanceID)
	if err != nil {
		return fmt.Errorf("parse vastai src instance ID %q: %w", srcInstanceID, err)
	}
	dstID, err := strconv.Atoi(dstInstanceID)
	if err != nil {
		return fmt.Errorf("parse vastai dst instance ID %q: %w", dstInstanceID, err)
	}
	return c.inner.CopyBetweenInstances(srcID, srcPath, dstID, dstPath)
}

func (c *CloudClient) SelfDestructCmd(providerInstanceID, rentalAPIKey string) string {
	return c.selfDestructCmdWithKey(providerInstanceID, rentalAPIKey)
}

// selfDestructCmdWithKey tries the per-instance Vast credentials first. When a
// rental-scoped key is supplied it falls back to that key on *any* failure
// (auth, network, missing var) — not just when CONTAINER_API_KEY is unset,
// because Vast has been observed issuing unauthorized container keys (wi1517).
// With no rental key the command uses only CONTAINER_API_KEY: the account key
// that creates instances never reaches one. On HTTP failure the helper writes
// "HTTP=<code> url=<url> body=<body>" to stderr so termination-intent.json's
// LastError distinguishes 401/403/404/5xx instead of all looking like
// "exit status 22".
//
// The rental key is passed through the WEFT_VAST_API_KEY environment variable
// rather than interpolated into the curl invocation. This keeps the literal key
// out of argv/process listings on the instance and prevents shell metacharacters
// in the key from breaking the request. The container-key path overrides the
// variable for that single _d call.
func (c *CloudClient) selfDestructCmdWithKey(providerInstanceID, rentalKey string) string {
	helper := `_d() { ` +
		`local url=$1 body code; body=$(mktemp); ` +
		`code=$(curl -sS -o "$body" -w '%{http_code}' -X DELETE "$url" ` +
		`-H "Authorization: Bearer ${WEFT_VAST_API_KEY:-}" 2>>"$body"); ` +
		`case "$code" in ` +
		`2*) rm -f "$body"; return 0;; ` +
		`*) printf 'HTTP=%s url=%s body=%s\n' "$code" "$url" ` +
		`"$(tr -d "\n" < "$body" | head -c 500)" >&2; rm -f "$body"; return 22;; ` +
		`esac; ` +
		`}; `
	containerAttempt := fmt.Sprintf(
		`{ [ -n "${CONTAINER_API_KEY:-}" ] && `+
			`WEFT_VAST_API_KEY="$CONTAINER_API_KEY" _d "https://console.vast.ai/api/v0/instances/${CONTAINER_ID:-%s}/"; }`,
		providerInstanceID,
	)
	if rentalKey == "" {
		return helper + containerAttempt
	}
	return fmt.Sprintf(`WEFT_VAST_API_KEY=%s; `, shellQuoteSingle(rentalKey)) +
		helper + containerAttempt +
		fmt.Sprintf(` || _d "https://console.vast.ai/api/v0/instances/%s/"`, providerInstanceID)
}

// VastLauncherKeySecret names the stored weft secret holding the launcher's
// own Vast.ai key. It is what `weft secret migrate` writes when it imports a
// plaintext key file, and `weft secret doctor` validates it with the
// read-only current-user probe. The rental-scoped key is campaign's
// "vast-rental" secret and is never used here.
const VastLauncherKeySecret = "vast"

// ReadAPIKey reads the launcher's Vast.ai API key: the stored `vast` secret
// first, then the vastai CLI's own config files (~/.config/vastai/vast_api_key,
// then ~/.vastai legacy). The CLI files belong to the vastai tool, not weft;
// weft never rewrites or removes them. A confirmed-missing stored secret
// falls through to the CLI files (documented precedence); an unreadable
// store is an error, because silently reading a different key from a file
// would change which account acts without anyone noticing.
func ReadAPIKey() (string, error) {
	key, err := secrets.Get(VastLauncherKeySecret)
	switch {
	case err == nil:
		if strings.TrimSpace(key) == "" {
			return "", fmt.Errorf("stored %s secret is empty", VastLauncherKeySecret)
		}
		return strings.TrimSpace(key), nil
	case errors.Is(err, secrets.ErrNotFound):
		// Confirmed absent: the CLI files remain the fallback.
	default:
		return "", fmt.Errorf("read stored %s secret: %w", VastLauncherKeySecret, err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("locate Vast key home: %w", err)
	}
	for _, path := range []string{
		filepath.Join(home, ".config", "vastai", "vast_api_key"),
		filepath.Join(home, ".vast_api_key"),
	} {
		data, err := os.ReadFile(path)
		if err == nil {
			return strings.TrimSpace(string(data)), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("read Vast key file %s: %w", path, err)
		}
	}
	return "", nil
}

// accountIdentityDomain versions the account fingerprint below.
const accountIdentityDomain = "weft.vastai.account.v1"

// AccountIdentity names the Vast.ai account and CLI configuration this client
// acts as, without contacting Vast.ai: a domain-separated SHA-256 fingerprint
// of the launcher credential that every CLI invocation resolves
// (ReadAPIKey, else the inherited VAST_API_KEY) and of the CLI path. The
// credential itself is never returned. Independently constructed clients
// that resolve the same credential and CLI share the identity; a different
// account never does. An unreadable or absent credential is an unknown
// identity (error), never a shared one.
func (c *Client) AccountIdentity() (string, error) {
	if c == nil {
		return "", errors.New("vastai client is nil")
	}
	key, err := ReadAPIKey()
	if err != nil {
		return "", fmt.Errorf("vastai account identity: %w", err)
	}
	if key == "" {
		key = strings.TrimSpace(os.Getenv(vastCredentialEnv))
	}
	if key == "" {
		return "", errors.New("vastai account identity: no launcher credential configured")
	}
	sum := sha256.Sum256([]byte(accountIdentityDomain + "\x00" + c.CLIPath + "\x00" + key))
	return "vastai:" + hex.EncodeToString(sum[:16]), nil
}

// AccountIdentity delegates to the wrapped client. Inner clients that cannot
// name their account (test doubles, custom adapters) report an unknown
// identity rather than inventing one.
func (c *CloudClient) AccountIdentity() (string, error) {
	if c == nil || c.inner == nil {
		return "", errors.New("vastai cloud client has no inner client")
	}
	identifier, ok := c.inner.(cloud.AccountIdentifier)
	if !ok {
		return "", fmt.Errorf("vastai client %T exposes no account identity", c.inner)
	}
	return identifier.AccountIdentity()
}

var _ cloud.AccountIdentifier = (*CloudClient)(nil)
var _ cloud.AccountIdentifier = (*Client)(nil)

// Inner returns the underlying VastaiClient for Vast.ai-specific operations.
func (c *CloudClient) Inner() VastaiClient {
	return c.inner
}

// machineIDToString converts a Vast.ai machine ID (int) to the cloud-layer
// string representation. Zero means unknown/unset and maps to empty string.
func shellQuoteSingle(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func machineIDToString(id int) string {
	if id == 0 {
		return ""
	}
	return strconv.Itoa(id)
}

func offerToCloud(o Offer) cloud.Offer {
	instanceType := o.InstanceType
	if instanceType == "" {
		instanceType = cloud.InstanceTypeOnDemand
	}
	return cloud.Offer{
		ProviderID:        strconv.Itoa(o.ID),
		Provider:          cloud.ProviderVastai,
		InstanceType:      instanceType,
		GPUName:           o.GPUName,
		NumGPUs:           o.NumGPUs,
		GPUMemGB:          o.GPUMemGB,
		CostPerHour:       o.CostPerHour,
		Reliability:       o.Reliability,
		DLPerf:            o.DLPerf,
		DataCenter:        o.Geolocation,
		DatacenterDriver:  o.DatacenterDriver,
		CUDAVersion:       o.CUDAVersion,
		DriverVersion:     o.DriverVersion,
		DiskSpaceGB:       o.DiskSpace,
		CPUCores:          int(o.CPUCores),
		CPUName:           o.CPUName,
		RAMGB:             ramGBFromMB(o.CPURAMMB),
		DownloadBandwidth: o.DownloadBandwidth,
		UploadBandwidth:   o.UploadBandwidth,
		NVLinkBandwidth:   o.NVLinkBandwidth,
		Verified:          o.Verified,
		MachineID:         machineIDToString(o.MachineID),
	}
}

func instanceToCloud(inst *Instance) *cloud.Instance {
	if inst == nil {
		return nil
	}
	return &cloud.Instance{
		ProviderID:     strconv.Itoa(inst.ID),
		Provider:       cloud.ProviderVastai,
		Status:         inst.Status,
		IntendedStatus: inst.IntendedStatus,
		StatusMsg:      inst.StatusMsg,
		SSHHost:        inst.SSHHost,
		SSHPort:        inst.SSHPort,
		CostPerHour:    inst.CostPerHour,
		DiskGB:         inst.DiskSpace,
		Label:          inst.Label,
		CPUCores:       int(inst.CPUCores),
		CPUName:        inst.CPUName,
		RAMGB:          ramGBFromMB(inst.CPURAMMB),
		MachineID:      machineIDToString(inst.MachineID),
	}
}

func ramGBFromMB(ramMB float64) int {
	if ramMB <= 0 {
		return 0
	}
	return int(ramMB / 1024)
}
