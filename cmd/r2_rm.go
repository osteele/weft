package cmd

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/spf13/cobra"
)

const (
	r2RemovePlanLifetime = 15 * time.Minute
	r2RemoveMaxCount     = 100
	r2RemoveMaxBytes     = 1 << 30
)

var managedR2KeyPrefixes = []string{
	"agents/", "allocation-checkpoints/", "artifacts/", "assets/", "blackboard/",
	"bootstrap/", "campaigns/", "donor/", "grace/", "hedge/", "instance/",
	"inventory/", "jobs/", "needs/", "source-closures/", "sources/",
	"uv-manifests/",
}

type r2RemoveClient interface {
	Bucket() string
	HeadObject(context.Context, string) (*r2.ObjectInfo, error)
	DeleteObject(context.Context, string) error
}

type r2RemovePlan struct {
	ID         string          `json:"id"`
	Bucket     string          `json:"bucket"`
	Keys       []r2RemoveEntry `json:"keys"`
	Bytes      int64           `json:"bytes"`
	AllowLarge bool            `json:"allow_large,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	ExpiresAt  time.Time       `json:"expires_at"`
	Hash       string          `json:"hash"`
}

type r2RemoveEntry struct {
	Key           string `json:"key"`
	Size          int64  `json:"size"`
	ETag          string `json:"etag"`
	AllowedPrefix string `json:"allowed_prefix"`
}

type r2RemoveAudit struct {
	PlanHash string          `json:"plan_hash"`
	Keys     []r2RemoveEntry `json:"keys"`
	Bytes    int64           `json:"bytes"`
	Time     time.Time       `json:"time"`
	Outcome  string          `json:"outcome"`
}

var r2RemoveCmd = &cobra.Command{
	Use:   "rm (--plan <key>... | --apply <plan-id>)",
	Short: "Safely remove exact scratch objects from R2",
	Args:  cobra.ArbitraryArgs,
	RunE:  runR2Remove,
}

var (
	r2RemovePlanKeys []string
	r2RemoveApplyID  string
	r2RemoveAllowBig bool
	r2RemoveClientFn                 = func() (r2RemoveClient, error) { return newR2ClientFromEnvOrConfig() }
	r2RemovePresence presenceChecker = localAuthenticationPresence{}
	r2RemoveNow                      = time.Now
)

func init() {
	r2Cmd.AddCommand(r2RemoveCmd)
	r2RemoveCmd.Flags().StringArrayVar(&r2RemovePlanKeys, "plan", nil, "Plan exact object keys for deletion")
	r2RemoveCmd.Flags().StringVar(&r2RemoveApplyID, "apply", "", "Apply a previously created plan")
	r2RemoveCmd.Flags().BoolVar(&r2RemoveAllowBig, "allow-large", false, "Allow plans above the default object count or byte cap")
}

func runR2Remove(cmd *cobra.Command, args []string) error {
	planSelected := cmd.Flags().Changed("plan")
	if len(args) > 0 {
		if !planSelected || r2RemoveApplyID != "" {
			return errors.New("keys are accepted only after --plan")
		}
		r2RemovePlanKeys = append(r2RemovePlanKeys, args...)
	}
	if (planSelected || len(r2RemovePlanKeys) > 0) == (r2RemoveApplyID != "") {
		return errors.New("specify exactly one of --plan <key>... or --apply <plan-id>")
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	client, err := r2RemoveClientFn()
	if err != nil {
		return err
	}
	if r2RemoveApplyID != "" {
		return applyR2Remove(ctx, cmd, client, r2RemoveApplyID)
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load R2 removal configuration: %w", err)
	}
	plan, err := makeR2RemovePlan(ctx, client, r2RemovePlanKeys, cfg.R2.DeletablePrefixes, r2RemoveAllowBig, r2RemoveNow())
	if err != nil {
		return err
	}
	if err := saveR2RemovePlan(plan); err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Plan %s: %d objects, %d bytes in bucket %s; expires %s\n", plan.ID, len(plan.Keys), plan.Bytes, plan.Bucket, plan.ExpiresAt.Format(time.RFC3339))
	for _, entry := range plan.Keys {
		fmt.Fprintf(cmd.OutOrStdout(), "  %s\t%d bytes\tETag %s\tallowed by %s\n", entry.Key, entry.Size, entry.ETag, entry.AllowedPrefix)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Apply with: weft r2 rm --apply %s\n", plan.ID)
	return nil
}

func makeR2RemovePlan(ctx context.Context, client r2RemoveClient, keys []string, allowedPrefixes []string, allowLarge bool, now time.Time) (r2RemovePlan, error) {
	if err := validateR2RemovePrefixes(allowedPrefixes); err != nil {
		return r2RemovePlan{}, fmt.Errorf("invalid [r2] deletable_prefixes: %w", err)
	}
	if len(keys) == 0 {
		return r2RemovePlan{}, errors.New("--plan requires at least one exact key")
	}
	if !allowLarge && len(keys) > r2RemoveMaxCount {
		return r2RemovePlan{}, fmt.Errorf("plan exceeds cap (%d objects, %d bytes); pass --allow-large to override", r2RemoveMaxCount, r2RemoveMaxBytes)
	}
	seen := make(map[string]struct{}, len(keys))
	plan := r2RemovePlan{Bucket: client.Bucket(), AllowLarge: allowLarge, CreatedAt: now.UTC(), ExpiresAt: now.UTC().Add(r2RemovePlanLifetime)}
	for _, key := range keys {
		if !isExactR2RemoveKey(key) {
			return r2RemovePlan{}, fmt.Errorf("%q is not an exact R2 key", key)
		}
		if _, ok := seen[key]; ok {
			return r2RemovePlan{}, fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = struct{}{}
		allowedPrefix := matchingR2RemovePrefix(key, allowedPrefixes)
		if allowedPrefix == "" {
			return r2RemovePlan{}, fmt.Errorf("refusing key %q: it does not match an allowed [r2] deletable_prefixes entry", key)
		}
		info, err := client.HeadObject(ctx, key)
		if err != nil || info == nil {
			if err == nil {
				err = errors.New("HEAD returned no metadata")
			}
			return r2RemovePlan{}, fmt.Errorf("cannot verify key %q: %w", key, err)
		}
		if info.SizeBytes < 0 || info.ETag == "" {
			return r2RemovePlan{}, fmt.Errorf("HEAD for %q returned invalid size or empty ETag", key)
		}
		plan.Keys = append(plan.Keys, r2RemoveEntry{Key: key, Size: info.SizeBytes, ETag: info.ETag, AllowedPrefix: allowedPrefix})
		nextBytes := plan.Bytes + info.SizeBytes
		if nextBytes < plan.Bytes {
			return r2RemovePlan{}, errors.New("total object size overflows int64")
		}
		plan.Bytes = nextBytes
	}
	if !allowLarge && (len(plan.Keys) > r2RemoveMaxCount || plan.Bytes > r2RemoveMaxBytes) {
		return r2RemovePlan{}, fmt.Errorf("plan exceeds cap (%d objects, %d bytes); pass --allow-large to override", r2RemoveMaxCount, r2RemoveMaxBytes)
	}
	idBytes := make([]byte, 12)
	if _, err := rand.Read(idBytes); err != nil {
		return r2RemovePlan{}, fmt.Errorf("generate plan id: %w", err)
	}
	plan.ID = hex.EncodeToString(idBytes)
	hash, err := hashR2RemovePlan(plan)
	if err != nil {
		return r2RemovePlan{}, err
	}
	plan.Hash = hash
	return plan, nil
}

func isExactR2RemoveKey(key string) bool {
	return key != "" && !strings.ContainsAny(key, "*?[]")
}

func validateR2RemovePlan(plan r2RemovePlan) error {
	if len(plan.Keys) == 0 {
		return errors.New("plan contains no object keys")
	}
	if !plan.AllowLarge && len(plan.Keys) > r2RemoveMaxCount {
		return errors.New("plan exceeds the default object-count cap")
	}
	seen := make(map[string]struct{}, len(plan.Keys))
	var total int64
	for _, entry := range plan.Keys {
		if !isExactR2RemoveKey(entry.Key) {
			return fmt.Errorf("%q is not an exact R2 key", entry.Key)
		}
		if err := validateR2RemovePrefixes([]string{entry.AllowedPrefix}); err != nil || !strings.HasPrefix(entry.Key, entry.AllowedPrefix) {
			return fmt.Errorf("plan key %q has invalid allowed prefix %q", entry.Key, entry.AllowedPrefix)
		}
		if _, ok := seen[entry.Key]; ok {
			return fmt.Errorf("plan contains duplicate key %q", entry.Key)
		}
		seen[entry.Key] = struct{}{}
		if entry.Size < 0 || entry.ETag == "" {
			return fmt.Errorf("plan contains invalid size or ETag for %q", entry.Key)
		}
		next := total + entry.Size
		if next < total {
			return errors.New("plan total object size overflows int64")
		}
		total = next
	}
	if total != plan.Bytes {
		return fmt.Errorf("plan byte total %d does not match key sizes %d", plan.Bytes, total)
	}
	if !plan.AllowLarge && total > r2RemoveMaxBytes {
		return errors.New("plan exceeds the default byte cap")
	}
	return nil
}

func validateR2RemovePrefixes(prefixes []string) error {
	for _, prefix := range prefixes {
		if prefix == "" || !strings.HasSuffix(prefix, "/") {
			return fmt.Errorf("prefix %q must be non-empty and end in '/'", prefix)
		}
		for _, managed := range managedR2KeyPrefixes {
			if strings.HasPrefix(prefix, managed) || strings.HasPrefix(managed, prefix) {
				return fmt.Errorf("prefix %q overlaps Weft-managed namespace %q", prefix, managed)
			}
		}
	}
	return nil
}

func matchingR2RemovePrefix(key string, prefixes []string) string {
	for _, prefix := range prefixes {
		if strings.HasPrefix(key, prefix) {
			return prefix
		}
	}
	return ""
}

func hashR2RemovePlan(plan r2RemovePlan) (string, error) {
	plan.Hash = ""
	data, err := json.Marshal(plan)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:]), nil
}

func r2RemoveDir() (string, error) {
	state, err := appdirs.StateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(state, "r2-rm"), nil
}

func saveR2RemovePlan(plan r2RemovePlan) error {
	dir, err := r2RemoveDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create R2 removal state directory: %w", err)
	}
	data, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, plan.ID+".json"), data, 0o600)
}

func r2RemovePresenceDescription(plan r2RemovePlan) string {
	return fmt.Sprintf("delete %d objects (%s) from R2 bucket %s", len(plan.Keys), r2RemoveHumanBytes(plan.Bytes), plan.Bucket)
}

func r2RemoveHumanBytes(size int64) string {
	formatted := formatBytesIEC(size)
	decimal := strings.LastIndexByte(formatted, '.')
	if decimal < 0 {
		return formatted
	}
	unit := strings.LastIndexByte(formatted, ' ')
	return formatted[:decimal+2] + formatted[unit:]
}

func applyR2Remove(ctx context.Context, cmd *cobra.Command, client r2RemoveClient, id string) error {
	if strings.ContainsAny(id, `/\\`) || id == "" {
		return errors.New("invalid plan id")
	}
	dir, err := r2RemoveDir()
	if err != nil {
		return err
	}
	planPath := filepath.Join(dir, id+".json")
	data, err := os.ReadFile(planPath)
	if err != nil {
		return fmt.Errorf("read R2 removal plan: %w", err)
	}
	var plan r2RemovePlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return fmt.Errorf("decode R2 removal plan: %w", err)
	}
	if plan.ID != id {
		return errors.New("plan ID does not match its file")
	}
	hash, err := hashR2RemovePlan(plan)
	if err != nil || hash != plan.Hash {
		return errors.New("plan integrity check failed (plan is tampered or corrupt)")
	}
	if err := validateR2RemovePlan(plan); err != nil {
		return fmt.Errorf("invalid R2 removal plan: %w", err)
	}
	if !r2RemoveNow().Before(plan.ExpiresAt) {
		return errors.New("R2 removal plan has expired")
	}
	if plan.Bucket != client.Bucket() {
		return errors.New("R2 removal plan bucket does not match configured bucket")
	}
	lockPath := filepath.Join(dir, id+".lock")
	lock, err := os.OpenFile(lockPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("another apply is active for plan %s (or a prior apply was interrupted): %w", id, err)
	}
	_ = lock.Close()
	defer os.Remove(lockPath)
	consumedPath := filepath.Join(dir, id+".consumed")
	if _, err := os.Stat(consumedPath); err == nil {
		return errors.New("R2 removal plan has already been consumed")
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check plan consumption: %w", err)
	}
	description := r2RemovePresenceDescription(plan)
	reason := fmt.Sprintf("%s with weft r2 rm (plan %.8s)", description, plan.ID)
	fmt.Fprintf(cmd.ErrOrStderr(), "Touch ID prompt from %q: approve to %s\n", "weft", description)
	result, err := r2RemovePresence.Check(ctx, reason)
	if err != nil || result == presenceUnavailable {
		if err != nil {
			return fmt.Errorf("user presence unavailable: %w", err)
		}
		return errors.New("user presence unavailable; apply requires macOS LocalAuthentication")
	}
	if result != presenceApproved {
		return errors.New("user presence denied; no objects deleted")
	}
	if !r2RemoveNow().Before(plan.ExpiresAt) {
		return errors.New("R2 removal plan has expired")
	}
	for _, entry := range plan.Keys {
		info, err := client.HeadObject(ctx, entry.Key)
		if err != nil || info == nil || info.SizeBytes != entry.Size || info.ETag != entry.ETag {
			return fmt.Errorf("refusing plan: object %q is missing or changed since planning", entry.Key)
		}
	}
	if err := appendR2RemoveAudit(dir, plan, "started", r2RemoveNow()); err != nil {
		return fmt.Errorf("prepare audit log: %w", err)
	}
	outcome := "success"
	for _, entry := range plan.Keys {
		if err := client.DeleteObject(ctx, entry.Key); err != nil {
			outcome = "partial_failure"
			auditErr := appendR2RemoveAudit(dir, plan, outcome, r2RemoveNow())
			consumeErr := os.WriteFile(consumedPath, []byte(plan.Hash+"\n"), 0o600)
			return errors.Join(fmt.Errorf("delete %q (plan consumed to prevent replay): %w", entry.Key, err), auditErr, consumeErr)
		}
	}
	if err := appendR2RemoveAudit(dir, plan, outcome, r2RemoveNow()); err != nil {
		return fmt.Errorf("objects deleted but audit append failed: %w", err)
	}
	if err := os.WriteFile(consumedPath, []byte(plan.Hash+"\n"), 0o600); err != nil {
		return fmt.Errorf("objects deleted and audited but could not mark plan consumed: %w", err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Deleted %d R2 objects (%d bytes) from plan %s\n", len(plan.Keys), plan.Bytes, plan.ID)
	return nil
}

func appendR2RemoveAudit(dir string, plan r2RemovePlan, outcome string, now time.Time) error {
	entry := r2RemoveAudit{PlanHash: plan.Hash, Keys: plan.Keys, Bytes: plan.Bytes, Time: now.UTC(), Outcome: outcome}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(dir, "audit.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(append(data, '\n')); err != nil {
		return err
	}
	return file.Sync()
}
