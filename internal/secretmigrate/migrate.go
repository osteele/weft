// Package secretmigrate moves Weft-owned plaintext credentials into the
// existing secret store and replaces the plaintext with secret:NAME
// references. It covers the legacy locations Weft itself reads today:
//
//   - config credential fields in config.toml or the legacy config.yaml that
//     Load falls back to ([r2], [r2.rental], [r2.inventory], the legacy
//     [vastai.r2] location, [edge.inbound], [edge.view], [llm] api_key)
//   - the legacy KEY=VALUE file ~/.config/weft/config
//   - fly-builder.env in the weft config directory
//   - ~/.config/weft/vastai/vast_api_key (weft-owned Vast.ai key file)
//
// Files owned by third-party tools are never rewritten or removed: the
// vastai CLI's ~/.config/vastai/vast_api_key and ~/.vast_api_key are
// imported at most (and labeled external); flyctl's ~/.fly/config.yml is
// entirely outside the migration.
//
// The engine writes every secret and reads it back before touching any
// source, so a store or readback failure leaves every original credential in
// place and usable. There are no plaintext backups or journals: a failed
// rewrite is repaired by re-running the migration, which is idempotent.
package secretmigrate

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/osteele/weft/internal/secrets"
)

// Store is the secret-store seam the engine writes through. Tests inject a
// failing implementation to prove originals survive store errors; production
// uses the real store.
type Store interface {
	Get(name string) (string, error)
	Set(name, value string) error
}

type liveStore struct{}

func (liveStore) Get(name string) (string, error) { return secrets.Get(name) }
func (liveStore) Set(name, value string) error    { return secrets.Set(name, value) }

// Options configures one migration run. Zero fields default to the live
// config locations and the real secret store.
type Options struct {
	// Apply performs the migration. The default is a value-redacted dry run.
	Apply bool
	// Conflict selects the behavior when the store already holds a different
	// value under a target name: "" refuses the whole apply and names the
	// conflicts, "overwrite" stores the migrated value, "keep" leaves the
	// existing secret and points the source at it.
	Conflict string

	// Paths. Empty means the live location.
	ConfigPath           string   // config.toml
	YAMLConfigPath       string   // legacy config.yaml (active when config.toml is absent)
	LegacyConfigPath     string   // ~/.config/weft/config
	BuilderEnvPath       string   // ~/.config/weft/fly-builder.env
	VastKeyPath          string   // ~/.config/weft/vastai/vast_api_key
	ExternalVastKeyPaths []string // vastai CLI's own key files; never modified

	Store Store
}

// Plan actions.
const (
	// ActionStore writes the value to the store, then rewrites the source.
	ActionStore = "store"
	// ActionStored means the store already holds an equal value; only the
	// source is rewritten.
	ActionStored = "stored"
	// ActionConflict means the store holds a different value under the name.
	ActionConflict = "conflict"
)

// Item is one plaintext credential found at a supported legacy location.
type Item struct {
	// Source names the location, e.g. `config.toml [r2] access_key_id`.
	Source string
	// SecretName is the store name the value moves to.
	SecretName string
	// Value is the plaintext credential. Never rendered.
	Value string
	// External marks a file weft does not own: imported, never rewritten or
	// removed.
	External bool
	// Note explains nuances in words safe to print.
	Note string
	// aliases are existing secret names that may already hold this value;
	// the first equal match is referenced instead of storing a duplicate.
	aliases []string
}

// PlannedItem is an Item with the store comparison resolved.
type PlannedItem struct {
	Item
	Action   string
	existing string // compared before rewriting under --conflict keep
}

// ItemResult records what happened to one item.
type ItemResult struct {
	Source     string `json:"source"`
	SecretName string `json:"secret"`
	Action     string `json:"action"`
	Outcome    string `json:"outcome"` // "ok", "skipped", "failed"
	Detail     string `json:"detail,omitempty"`
	Err        string `json:"error,omitempty"`
}

// Report describes one run. It is value-redacted and safe to print or log.
type Report struct {
	DryRun        bool         `json:"dry_run"`
	Items         []ItemResult `json:"items"`
	Notes         []string     `json:"notes,omitempty"`
	Failed        bool         `json:"failed"`
	ConflictNames []string     `json:"conflicts,omitempty"`
}

// ConflictError reports the apply refusal caused by differing existing
// secrets. It names every conflicting secret, never a value.
type ConflictError struct {
	Names []string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("store already holds different values for %v: "+
		"re-run with --conflict overwrite to replace them, or --conflict keep to reference the existing values",
		e.Names)
}

// SourceCollisionError reports Weft-owned sources whose contradictory values
// map to the same target secret name. The run is refused before any store
// write: with contradictory inputs there is no safe silent choice, and
// --conflict keep/overwrite decide what happens to an EXISTING store value,
// never which input source wins. Equal-value duplicates coalesce instead.
// The error lists source and name provenance only, never values.
type SourceCollisionError struct {
	// Names are the affected store names, sorted.
	Names []string
	// Sources maps each affected name to the source labels targeting it.
	Sources map[string][]string
}

func (e *SourceCollisionError) Error() string {
	var parts []string
	for _, name := range e.Names {
		parts = append(parts, fmt.Sprintf("%s <- %s", name, strings.Join(e.Sources[name], ", ")))
	}
	return fmt.Sprintf("conflicting input sources target the same secret names with different values "+
		"(keep/overwrite decide the existing store, not which input wins); resolve the ambiguity and rerun: %s",
		strings.Join(parts, "; "))
}

// Run inventories the supported legacy credential locations and, when
// opts.Apply is set, performs the migration.
func Run(opts Options) (Report, error) {
	fillDefaults(&opts)

	items, notes, err := inventory(opts)
	if err != nil {
		return Report{Notes: notes}, err
	}

	plan := make([]PlannedItem, 0, len(items))
	// plannedValues is the view of names this run has already decided to
	// store, so alias items planned later see values stored earlier in the
	// same run even though no store write has happened yet.
	plannedValues := map[string]string{}
	// Items with alias candidates are planned last, so a conventional name
	// stored earlier in the same run (for example openrouter_api_key from
	// the legacy config file) is visible to the alias comparison.
	ordered := make([]Item, 0, len(items))
	for _, item := range items {
		if len(item.aliases) == 0 {
			ordered = append(ordered, item)
		}
	}
	for _, item := range items {
		if len(item.aliases) > 0 {
			ordered = append(ordered, item)
		}
	}
	for _, item := range ordered {
		planned, err := planItem(opts.Store, item, plannedValues)
		if err != nil {
			return Report{Notes: notes}, fmt.Errorf("read secret %q to compare: %s", item.SecretName, redactStoreError(err, item.Value))
		}
		plan = append(plan, planned)
		if planned.Action != ActionConflict {
			plannedValues[planned.SecretName] = planned.Value
		}
	}

	report := Report{DryRun: !opts.Apply, Notes: notes}
	for _, p := range plan {
		report.Items = append(report.Items, planResult(p))
	}

	// Refuse contradictory input sources targeting one name before any
	// store write. Equal-value duplicates coalesce: every source is
	// rewritten to reference the one stored value.
	collisionNames, collisionSources := sourceCollisions(plan)
	if len(collisionNames) > 0 {
		report.Failed = true
		report.ConflictNames = collisionNames
		return report, &SourceCollisionError{Names: collisionNames, Sources: collisionSources}
	}
	conflicts := conflictNames(plan)
	report.ConflictNames = conflicts
	if len(conflicts) > 0 && opts.Apply && opts.Conflict == "" {
		report.Failed = true
		return report, &ConflictError{Names: conflicts}
	}

	if !opts.Apply {
		return report, nil
	}

	// Capture every owned source before writes. Before each destructive rewrite
	// compare the entire file, not only its credential fields: concurrent edits
	// to unrelated settings must not be replaced by a stale migration plan.
	originals, err := snapshotOwnedSources(opts, plan)
	if err != nil {
		return report, err
	}

	// Phase A: every store write and readback. A failure here aborts before
	// any source is rewritten, so all originals remain usable.
	if failed := storePhase(opts, plan, &report); failed {
		report.Failed = true
		return report, nil
	}

	// Phase B: replace the plaintext. A failure here leaves the stored secret
	// in place and the original plaintext untouched; re-running repairs it.
	rewritePhase(opts, plan, originals, &report)
	report.Failed = reportFailed(report)
	return report, nil
}

func fillDefaults(opts *Options) {
	if opts.Store == nil {
		opts.Store = liveStore{}
	}
	if opts.ConfigPath == "" {
		opts.ConfigPath = configPath()
	}
	if opts.YAMLConfigPath == "" {
		opts.YAMLConfigPath = yamlConfigPath()
	}
	dir := configDir()
	if opts.LegacyConfigPath == "" && dir != "" {
		opts.LegacyConfigPath = dir + "/config"
	}
	if opts.BuilderEnvPath == "" && dir != "" {
		opts.BuilderEnvPath = dir + "/fly-builder.env"
	}
	if opts.VastKeyPath == "" && dir != "" {
		opts.VastKeyPath = dir + "/vastai/vast_api_key"
	}
	if opts.ExternalVastKeyPaths == nil {
		opts.ExternalVastKeyPaths = externalVastKeyPaths()
	}
}

func planItem(store Store, item Item, plannedValues map[string]string) (PlannedItem, error) {
	// Alias preference: an existing conventional name that already holds the
	// same value wins over storing a duplicate under a new name — whether it
	// was already in the store or is planned earlier in this same run. A
	// differing alias is ignored — the canonical name is free, so there is
	// no conflict.
	for _, name := range item.aliases {
		if existing, ok := plannedValues[name]; ok {
			if existing == item.Value {
				item.SecretName = name
				return PlannedItem{Item: item, Action: ActionStored}, nil
			}
			continue
		}
		existing, err := store.Get(name)
		if errors.Is(err, secrets.ErrNotFound) {
			continue
		}
		if err != nil {
			return PlannedItem{}, err
		}
		if existing == item.Value {
			item.SecretName = name
			return PlannedItem{Item: item, Action: ActionStored}, nil
		}
	}
	if existing, ok := plannedValues[item.SecretName]; ok {
		// An equal-value source planned for this name earlier in the run
		// coalesces; a different one is left for the source-collision
		// refusal, which sees both items and names their provenance.
		if existing == item.Value {
			return PlannedItem{Item: item, Action: ActionStored}, nil
		}
		return PlannedItem{Item: item, Action: ActionStore}, nil
	}
	existing, err := store.Get(item.SecretName)
	switch {
	case errors.Is(err, secrets.ErrNotFound):
		return PlannedItem{Item: item, Action: ActionStore}, nil
	case err != nil:
		return PlannedItem{}, err
	case existing == item.Value:
		return PlannedItem{Item: item, Action: ActionStored}, nil
	default:
		return PlannedItem{Item: item, Action: ActionConflict, existing: existing}, nil
	}
}

// sourceCollisions reports planned items whose contradictory values share a
// target name, with each name's source labels for the refusal message.
func sourceCollisions(plan []PlannedItem) ([]string, map[string][]string) {
	values := map[string]string{}
	conflicts := map[string]bool{}
	sources := map[string][]string{}
	for _, p := range plan {
		if old, ok := values[p.SecretName]; ok && old != p.Value {
			conflicts[p.SecretName] = true
		} else {
			values[p.SecretName] = p.Value
		}
		sources[p.SecretName] = append(sources[p.SecretName], p.Source)
	}
	var names []string
	for name := range conflicts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, sources
}

func conflictNames(plan []PlannedItem) []string {
	var names []string
	for _, p := range plan {
		if p.Action == ActionConflict {
			names = append(names, p.SecretName)
		}
	}
	return names
}

func planResult(p PlannedItem) ItemResult {
	detail := ""
	switch p.Action {
	case ActionStored:
		detail = "secret already stored with the same value; source would be rewritten to reference it"
	case ActionConflict:
		detail = "secret exists with a different value; choose --conflict overwrite or --conflict keep"
	}
	if p.Note != "" {
		detail = joinNote(detail, p.Note)
	}
	return ItemResult{
		Source:     p.Source,
		SecretName: p.SecretName,
		Action:     p.Action,
		Outcome:    "ok",
		Detail:     detail,
	}
}

func storePhase(opts Options, plan []PlannedItem, report *Report) (failed bool) {
	for i, p := range plan {
		result := ItemResult{Source: p.Source, SecretName: p.SecretName, Action: p.Action, Outcome: "ok"}
		store := func() bool {
			if err := opts.Store.Set(p.SecretName, p.Value); err != nil {
				result.Outcome = "failed"
				result.Action = "store-write"
				result.Err = redactStoreError(err, p.Value)
				return false
			}
			stored, err := opts.Store.Get(p.SecretName)
			if err != nil {
				result.Outcome = "failed"
				result.Action = "readback"
				result.Err = "read back after store: " + redactStoreError(err, p.Value)
				return false
			}
			if stored != p.Value {
				result.Outcome = "failed"
				result.Action = "readback"
				result.Err = "stored value does not read back identically"
				return false
			}
			result.Detail = "stored and read back"
			return true
		}
		switch p.Action {
		case ActionStore:
			if !store() {
				report.Items = upsertItemResult(report.Items, i, result)
				return true
			}
			result.Detail = joinNote(result.Detail, p.Note)
		case ActionStored:
			stored, err := opts.Store.Get(p.SecretName)
			if err != nil || stored != p.Value {
				result.Outcome = "failed"
				result.Action = "readback"
				result.Err = "existing secret no longer reads back identically"
				report.Items = upsertItemResult(report.Items, i, result)
				return true
			}
			result.Detail = joinNote("already stored and read back; nothing written", p.Note)
		case ActionConflict:
			if opts.Conflict == "keep" {
				stored, err := opts.Store.Get(p.SecretName)
				if err != nil || stored != p.existing {
					result.Outcome = "failed"
					result.Action = "readback"
					result.Err = "existing secret changed since planning; sources left in place"
					report.Items = upsertItemResult(report.Items, i, result)
					return true
				}
				result.Action = "keep-existing"
				result.Detail = "kept the existing secret; source will reference it"
			} else { // overwrite; the no-policy case refused the run earlier
				if !store() {
					report.Items = upsertItemResult(report.Items, i, result)
					return true
				}
				result.Detail = "existing secret overwritten and read back"
			}
		}
		report.Items = upsertItemResult(report.Items, i, result)
	}
	return false
}

// upsertItemResult replaces the plan-phase placeholder at index i, or appends
// when the plan phase produced fewer entries than the store phase walks.
func upsertItemResult(items []ItemResult, i int, result ItemResult) []ItemResult {
	for i >= len(items) {
		items = append(items, ItemResult{})
	}
	items[i] = result
	return items
}

// rewritePhase replaces the plaintext sources. Items are grouped by surface
// so each file is rewritten once.
func snapshotOwnedSources(opts Options, plan []PlannedItem) (map[string][]byte, error) {
	originals := map[string][]byte{}
	for _, p := range plan {
		if p.External {
			continue
		}
		path := sourcePath(p.Source)
		switch {
		case strings.HasPrefix(p.Source, "config.toml "):
			path = opts.ConfigPath
		case strings.HasPrefix(p.Source, "config.yaml "):
			path = opts.YAMLConfigPath
		case p.Source == vastKeySource:
			path = opts.VastKeyPath
		}
		if _, ok := originals[path]; ok {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("snapshot %s before migration: %w", displayPath(path), err)
		}
		originals[path] = data
	}
	return originals, nil
}

func unchangedSource(path string, original []byte) error {
	current, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("verify %s before rewrite: %w", displayPath(path), err)
	}
	if !bytes.Equal(current, original) {
		return fmt.Errorf("%s changed since migration planning; leaving it in place", displayPath(path))
	}
	return nil
}

func rewritePhase(opts Options, plan []PlannedItem, originals map[string][]byte, report *Report) {
	var tomlItems, yamlItems, fileItems, vastItems []PlannedItem
	for _, p := range plan {
		switch {
		case p.External:
			// Imported values never rewrite their source.
		case strings.HasPrefix(p.Source, "config.toml "):
			tomlItems = append(tomlItems, p)
		case strings.HasPrefix(p.Source, "config.yaml "):
			yamlItems = append(yamlItems, p)
		case p.Source == vastKeySource:
			vastItems = append(vastItems, p)
		default:
			fileItems = append(fileItems, p)
		}
	}
	if len(tomlItems) > 0 {
		rewriteConfigTOML(opts.ConfigPath, tomlItems, originals[opts.ConfigPath], report)
	}
	if len(yamlItems) > 0 {
		rewriteConfigYAML(opts.YAMLConfigPath, yamlItems, originals[opts.YAMLConfigPath], report)
	}
	if len(fileItems) > 0 {
		rewriteEnvFiles(fileItems, originals, report)
	}
	for _, p := range vastItems {
		result := ItemResult{Source: p.Source, SecretName: p.SecretName, Action: "remove-source", Outcome: "ok"}
		readErr := verifyVastKeyBeforeRemoval(opts.VastKeyPath, originals[opts.VastKeyPath], p.Value)
		if readErr != nil {
			result.Outcome = "failed"
			result.Err = readErr.Error()
		} else if err := os.Remove(opts.VastKeyPath); err != nil {
			result.Outcome = "failed"
			result.Err = fmt.Sprintf("remove %s: %v", opts.VastKeyPath, err)
		} else {
			result.Detail = "removed weft-owned key file; the vastai CLI's own files were not touched"
		}
		report.Items = append(report.Items, result)
	}
}

// verifyVastKeyBeforeRemoval binds the removal to two independent checks: the
// whole-file snapshot taken before the store phase, and the value that was
// inventoried and verified in the store. The snapshot alone is not enough —
// a rotation that lands between inventory and the snapshot makes the snapshot
// itself hold the newer value, so a snapshot-only comparison would delete a
// key that was never stored. Changed content of any kind leaves the file in
// place; error text carries the path and status, never a key value.
func verifyVastKeyBeforeRemoval(path string, baseline []byte, inventoried string) error {
	current, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("cannot verify source before removal: %w", err)
	}
	if !bytes.Equal(current, baseline) {
		return fmt.Errorf("%s changed since migration planning; leaving it in place", displayPath(path))
	}
	if strings.TrimSpace(string(current)) != inventoried {
		return fmt.Errorf("%s changed since the value was inventoried; keeping the newer value in place", displayPath(path))
	}
	return nil
}

func redactStoreError(err error, value string) string {
	text := err.Error()
	if value != "" {
		text = strings.ReplaceAll(text, value, "[REDACTED]")
	}
	return secrets.RedactText(text)
}

func reportFailed(report Report) bool {
	for _, item := range report.Items {
		if item.Outcome == "failed" {
			return true
		}
	}
	return false
}

func joinNote(detail, note string) string {
	if detail == "" {
		return note
	}
	return detail + "; " + note
}
