package secretmigrate

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secrets"
)

// fixturePaths builds Options pointed at an isolated fixture tree.
type fixture struct {
	dir        string
	configPath string
	yamlPath   string
	legacyPath string
	builderEnv string
	vastKey    string
	external   string
	storePath  string
}

func newFixture(t *testing.T, configBody, legacyBody, builderBody, vastValue, externalValue string) fixture {
	t.Helper()
	dir := t.TempDir()
	f := fixture{
		dir:        dir,
		configPath: filepath.Join(dir, "config.toml"),
		yamlPath:   filepath.Join(dir, "config.yaml"),
		legacyPath: filepath.Join(dir, "config"),
		builderEnv: filepath.Join(dir, "fly-builder.env"),
		vastKey:    filepath.Join(dir, "vastai", "vast_api_key"),
		external:   filepath.Join(dir, "external-vast-api-key"),
		storePath:  filepath.Join(dir, "secrets.json"),
	}
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", f.storePath)
	write := func(path, body string) {
		t.Helper()
		if body == "" {
			return
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(f.configPath, configBody)
	write(f.legacyPath, legacyBody)
	write(f.builderEnv, builderBody)
	write(f.vastKey, vastValue)
	write(f.external, externalValue)
	return f
}

// writeYAML adds a legacy config.yaml to the fixture.
func (f fixture) writeYAML(t *testing.T, body string) {
	t.Helper()
	if err := os.WriteFile(f.yamlPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f fixture) options() Options {
	return Options{
		ConfigPath:           f.configPath,
		YAMLConfigPath:       f.yamlPath,
		LegacyConfigPath:     f.legacyPath,
		BuilderEnvPath:       f.builderEnv,
		VastKeyPath:          f.vastKey,
		ExternalVastKeyPaths: []string{f.external},
	}
}

const configFixtureBody = `# weft config
default_command = "list"

[r2]
bucket = "weft"                  # results bucket
access_key_id = "AKIALAUNCHER"
secret_access_key = "launcher-secret"

[r2.rental]
access_key_id = "AKIARENTAL"
secret_access_key = "rental-secret"

[llm]
provider = "openrouter"
api_key = "sk-or-legacy"
`

const legacyConfigFixtureBody = `# legacy config
ANTHROPIC_API_KEY=anthropic-legacy-key
OPENROUTER_API_KEY=sk-or-legacy
SLACK_WEBHOOK=https://hooks.slack.com/services/T000/B000/XXXX
NOTE=not a credential
`

const builderEnvFixtureBody = `# fly builder
WEFT_FLY_BUILDER_APP=weft-builder
WEFT_FLY_BUILDER_MACHINE=1781938f
export WEFT_FLY_BUILDER_TOKEN=fly-build-token
FLY_ACCESS_TOKEN=fly-plain-token
`

func TestDryRunRedactsValuesAndChangesNothing(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "vast-key-1", "")
	before := readAll(t, f)

	report, err := Run(f.options())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !report.DryRun {
		t.Fatal("default run should be a dry run")
	}
	var sources []string
	for _, item := range report.Items {
		sources = append(sources, item.Source)
		if strings.Contains(item.Detail, "AKIALAUNCHER") || strings.Contains(item.Detail, "launcher-secret") {
			t.Fatalf("dry run detail leaks a value: %q", item.Detail)
		}
	}
	for _, want := range []string{
		"config.toml r2.access_key_id",
		"config.toml r2.rental.secret_access_key",
		"config.toml llm.api_key",
		f.legacyPath + " ANTHROPIC_API_KEY",
		f.legacyPath + " SLACK_WEBHOOK",
		f.builderEnv + " WEFT_FLY_BUILDER_TOKEN",
		f.builderEnv + " FLY_ACCESS_TOKEN",
	} {
		found := false
		for _, s := range sources {
			if s == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("dry run missing source %q; got %v", want, sources)
		}
	}

	after := readAll(t, f)
	for path, body := range before {
		if body != after[path] {
			t.Fatalf("%s changed during a dry run", path)
		}
	}
	if names, err := secrets.List(); err != nil || len(names) != 0 {
		t.Fatalf("dry run stored secrets: %v, %v", names, err)
	}
}

func TestApplyMovesValuesAndRewritesSources(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "vast-key-1", "")
	report, err := Run(f.options())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	report, err = Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if report.Failed {
		t.Fatalf("apply failed: %+v", report.Items)
	}

	// Every value reached the store.
	for name, want := range map[string]string{
		"r2-access-key-id":            "AKIALAUNCHER",
		"r2-secret-access-key":        "launcher-secret",
		"r2-rental-access-key-id":     "AKIARENTAL",
		"r2-rental-secret-access-key": "rental-secret",
		"anthropic_api_key":           "anthropic-legacy-key",
		"slack_webhook":               "https://hooks.slack.com/services/T000/B000/XXXX",
		"weft_fly_builder_token":      "fly-build-token",
		"fly_access_token":            "fly-plain-token",
		"vast":                        "vast-key-1",
	} {
		got, err := secrets.Get(name)
		if err != nil || got != want {
			t.Fatalf("secret %s = %q, %v; want %q", name, got, err, want)
		}
	}
	// llm.api_key dedupes onto the conventional openrouter name.
	got, err := secrets.Get("openrouter_api_key")
	if err != nil || got != "sk-or-legacy" {
		t.Fatalf("openrouter_api_key = %q, %v", got, err)
	}
	if _, err := secrets.Get("llm-api-key"); !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("llm-api-key should not have been duplicated: %v", err)
	}

	// config.toml keeps comments, unrelated keys, and its other values.
	config := read(t, f.configPath)
	for _, want := range []string{
		"# weft config",
		`default_command = "list"`,
		`bucket = "weft"                  # results bucket`,
	} {
		if !strings.Contains(config, want) {
			t.Fatalf("config.toml lost %q:\n%s", want, config)
		}
	}
	if strings.Contains(config, "AKIALAUNCHER") || strings.Contains(config, "launcher-secret") {
		t.Fatalf("config.toml still holds plaintext credentials:\n%s", config)
	}
	for _, want := range []string{
		`access_key_id = "secret:r2-access-key-id"`,
		`secret_access_key = "secret:r2-secret-access-key"`,
		`access_key_id = "secret:r2-rental-access-key-id"`,
		`api_key = "secret:openrouter_api_key"`,
	} {
		if !strings.Contains(config, want) {
			t.Fatalf("config.toml missing %q:\n%s", want, config)
		}
	}

	// The legacy file keeps comments and unrelated lines; migrated lines
	// reference the store.
	legacy := read(t, f.legacyPath)
	if !strings.Contains(legacy, "# legacy config") || !strings.Contains(legacy, "NOTE=not a credential") {
		t.Fatalf("legacy file lost unrelated content:\n%s", legacy)
	}
	if strings.Contains(legacy, "anthropic-legacy-key") {
		t.Fatalf("legacy file still holds plaintext:\n%s", legacy)
	}
	if !strings.Contains(legacy, "ANTHROPIC_API_KEY=secret:anthropic_api_key") {
		t.Fatalf("legacy file missing reference:\n%s", legacy)
	}

	// fly-builder.env keeps the non-secret builder config, the export
	// prefix, and the unexported FLY key gets a note-worthy import.
	builder := read(t, f.builderEnv)
	if !strings.Contains(builder, "WEFT_FLY_BUILDER_APP=weft-builder") ||
		!strings.Contains(builder, "export WEFT_FLY_BUILDER_TOKEN=secret:weft_fly_builder_token") {
		t.Fatalf("fly-builder.env rewritten incorrectly:\n%s", builder)
	}

	// The weft-owned vast key file is gone; its value is in the store.
	if _, err := os.Stat(f.vastKey); !os.IsNotExist(err) {
		t.Fatalf("vast key file still exists: %v", err)
	}

	// The rewritten config still loads and the fields hold references.
	assertConfigReferencesLoad(t, f.configPath)
}

func applyOptions(opts Options) Options {
	opts.Apply = true
	return opts
}

func TestApplyIsIdempotent(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "vast-key-1", "")
	if _, err := Run(applyOptions(f.options())); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	first := readAll(t, f)
	second, err := Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if second.Failed {
		t.Fatalf("second apply failed: %+v", second.Items)
	}
	if len(second.Items) != 0 {
		t.Fatalf("second apply found work to do: %+v", second.Items)
	}
	secondState := readAll(t, f)
	for path, body := range first {
		if body != secondState[path] {
			t.Fatalf("%s changed on the idempotent re-run", path)
		}
	}
}

func TestConflictingSecretIsNotSilentlyOverwritten(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	useTestStore(t, f)
	if err := secrets.Set("r2-access-key-id", "existing-different-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}

	report, err := Run(applyOptions(f.options()))
	var conflict *ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want ConflictError", err)
	}
	if len(conflict.Names) == 0 || !contains(conflict.Names, "r2-access-key-id") {
		t.Fatalf("conflict names = %v", conflict.Names)
	}
	if got := read(t, f.configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("refused apply still rewrote the config:\n%s", got)
	}
	got, _ := secrets.Get("r2-access-key-id")
	if got != "existing-different-value" {
		t.Fatalf("existing secret changed: %q", got)
	}
	_ = report

	// --conflict keep: the existing secret wins, the field references it.
	keep := applyOptions(f.options())
	keep.Conflict = "keep"
	if _, err := Run(keep); err != nil {
		t.Fatalf("apply --conflict keep: %v", err)
	}
	got, _ = secrets.Get("r2-access-key-id")
	if got != "existing-different-value" {
		t.Fatalf("keep overwrote the existing secret: %q", got)
	}
	if config := read(t, f.configPath); !strings.Contains(config, `access_key_id = "secret:r2-access-key-id"`) {
		t.Fatalf("keep did not rewrite the field to the reference:\n%s", config)
	}
}

func TestConflictingSecretOverwriteRequiresExplicitFlag(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	useTestStore(t, f)
	if err := secrets.Set("r2-secret-access-key", "older-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	overwrite := applyOptions(f.options())
	overwrite.Conflict = "overwrite"
	if _, err := Run(overwrite); err != nil {
		t.Fatalf("apply --conflict overwrite: %v", err)
	}
	got, _ := secrets.Get("r2-secret-access-key")
	if got != "launcher-secret" {
		t.Fatalf("overwrite did not store the migrated value: %q", got)
	}
}

// failingStore fails every write, simulating a Keychain or disk error.
type failingStore struct{}

func (failingStore) Get(name string) (string, error) {
	return "", secrets.ErrNotFound
}

func (failingStore) Set(name, value string) error {
	return errors.New("injected store failure")
}

func TestStoreFailureLeavesOriginalsUsable(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "vast-key-1", "")
	opts := f.options()
	opts.Store = failingStore{}
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply with failing store returned an error instead of a report: %v", err)
	}
	if !report.Failed {
		t.Fatal("expected the run to report failure")
	}
	// Every original source is untouched and still parseable.
	if got := read(t, f.configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("config was rewritten despite store failure:\n%s", got)
	}
	if got := read(t, f.legacyPath); !strings.Contains(got, "anthropic-legacy-key") {
		t.Fatalf("legacy file was rewritten despite store failure:\n%s", got)
	}
	if _, err := os.Stat(f.vastKey); err != nil {
		t.Fatalf("vast key file removed despite store failure: %v", err)
	}
	var failed []string
	for _, item := range report.Items {
		if item.Outcome == "failed" {
			failed = append(failed, item.Source+" ("+item.Action+")")
		}
	}
	if len(failed) == 0 {
		t.Fatalf("no failed step reported: %+v", report.Items)
	}
}

// unreadableStore fails reads during planning, simulating an unlocked
// Keychain. The run must fail visibly and touch nothing.
type unreadableStore struct{}

func (unreadableStore) Get(name string) (string, error) {
	return "", errors.New("injected read failure")
}

func (unreadableStore) Set(name, value string) error {
	return errors.New("injected store failure")
}

func TestUnreadableStoreFailsVisiblyWithoutTouchingSources(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "vast-key-1", "")
	opts := f.options()
	opts.Store = unreadableStore{}
	if _, err := Run(applyOptions(opts)); err == nil {
		t.Fatal("expected a visible error for an unreadable store")
	}
	if got := read(t, f.configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("config was rewritten despite unreadable store:\n%s", got)
	}
}

// partialStore records writes and can fail a later one.
type recordingStore struct {
	writes  map[string]string
	failOn  string
	claimed bool
}

func (s *recordingStore) Get(name string) (string, error) {
	if value, ok := s.writes[name]; ok {
		return value, nil
	}
	return "", secrets.ErrNotFound
}

func (s *recordingStore) Set(name, value string) error {
	if name == s.failOn {
		s.claimed = true
		return errors.New("injected failure")
	}
	if s.writes == nil {
		s.writes = map[string]string{}
	}
	s.writes[name] = value
	return nil
}

func TestPartialStoreFailureKeepsAllSources(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "", "")
	store := &recordingStore{failOn: "r2-rental-access-key-id"}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if !report.Failed {
		t.Fatalf("expected failure report, got %+v, %v", report, err)
	}
	if got := read(t, f.configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("config rewritten despite partial failure:\n%s", got)
	}
	if got := read(t, f.legacyPath); !strings.Contains(got, "anthropic-legacy-key") {
		t.Fatalf("legacy file rewritten despite partial failure:\n%s", got)
	}
}

func TestReadbackMismatchLeavesSourceUntouched(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	store := &corruptingStore{corrupt: "r2-access-key-id"}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if !report.Failed {
		t.Fatalf("expected failure report, got %+v, %v", report, err)
	}
	if got := read(t, f.configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("config rewritten despite readback mismatch:\n%s", got)
	}
	for _, item := range report.Items {
		if item.Action == "readback" && item.Outcome == "failed" {
			return
		}
	}
	t.Fatalf("readback failure not reported: %+v", report.Items)
}

// corruptingStore silently stores a different value for one name.
type corruptingStore struct {
	corrupt string
	writes  map[string]string
}

func (s *corruptingStore) Get(name string) (string, error) {
	if value, ok := s.writes[name]; ok {
		return value, nil
	}
	return "", secrets.ErrNotFound
}

func (s *corruptingStore) Set(name, value string) error {
	if s.writes == nil {
		s.writes = map[string]string{}
	}
	if name == s.corrupt {
		value = "tampered"
	}
	s.writes[name] = value
	return nil
}

func TestExternalVastKeyFileIsImportedButNeverRemoved(t *testing.T) {
	f := newFixture(t, "", "", "", "", "external-vast-key")
	opts := f.options()
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if report.Failed {
		t.Fatalf("apply failed: %+v", report.Items)
	}
	got, err := secrets.Get("vast")
	if err != nil || got != "external-vast-key" {
		t.Fatalf("vast = %q, %v", got, err)
	}
	if _, err := os.Stat(f.external); err != nil {
		t.Fatalf("external file was removed: %v", err)
	}
	for _, item := range report.Items {
		if item.Source == "external: "+f.external && !strings.Contains(item.Detail, "vastai CLI") {
			t.Fatalf("external import missing ownership note: %+v", item)
		}
	}
}

func TestExternalVastKeyFileEqualsWeftOwnedValueIsANote(t *testing.T) {
	f := newFixture(t, "", "", "", "same-vast-key", "same-vast-key")
	report, err := Run(f.options())
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if len(report.Items) != 1 {
		t.Fatalf("expected only the weft-owned item, got %+v", report.Items)
	}
	if len(report.Notes) == 0 || !strings.Contains(report.Notes[0], f.external) {
		t.Fatalf("expected an external note, got %v", report.Notes)
	}
}

func TestScannersSeeReferencesAfterMigration(t *testing.T) {
	f := newFixture(t, configFixtureBody, legacyConfigFixtureBody, builderEnvFixtureBody, "", "")
	if _, err := Run(applyOptions(f.options())); err != nil {
		t.Fatalf("apply: %v", err)
	}
	configRefs, err := ScanConfigReferences(f.configPath)
	if err != nil {
		t.Fatalf("ScanConfigReferences: %v", err)
	}
	found := map[string]string{}
	for _, ref := range configRefs {
		found[ref.Location] = ref.SecretName
	}
	if found["r2.access_key_id"] != "r2-access-key-id" || found["llm.api_key"] != "openrouter_api_key" {
		t.Fatalf("config references = %v", found)
	}
	legacyRefs, err := LegacyConfigReferences(f.legacyPath)
	if err != nil {
		t.Fatalf("LegacyConfigReferences: %v", err)
	}
	if len(legacyRefs) == 0 {
		t.Fatal("no legacy references found after migration")
	}
	envRefs, err := EnvFileReferences(f.builderEnv)
	if err != nil {
		t.Fatalf("EnvFileReferences: %v", err)
	}
	if len(envRefs) != 2 {
		t.Fatalf("env references = %+v", envRefs)
	}
	pairs, err := R2CredentialPairs(f.configPath)
	if err != nil {
		t.Fatalf("R2CredentialPairs: %v", err)
	}
	var launcher *R2CredentialPair
	for i := range pairs {
		if pairs[i].Table == "r2" {
			launcher = &pairs[i]
		}
	}
	if launcher == nil || launcher.AccessKeyIDRef != "r2-access-key-id" ||
		launcher.SecretAccessKeyRef != "r2-secret-access-key" ||
		launcher.Bucket != "weft" {
		t.Fatalf("r2 pair = %+v", launcher)
	}
}

func useTestStore(t *testing.T, f fixture) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", f.storePath)
}

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func readAll(t *testing.T, f fixture) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, path := range []string{f.configPath, f.yamlPath, f.legacyPath, f.builderEnv, f.vastKey, f.external} {
		if _, err := os.Stat(path); err != nil {
			continue
		}
		out[path] = read(t, path)
	}
	return out
}

func contains(names []string, want string) bool {
	for _, name := range names {
		if name == want {
			return true
		}
	}
	return false
}

// meddlingStore runs a hook on the first Set, simulating a concurrent change
// to a plaintext source between inventory and the rewrite phase, and an
// optional hook on the first Get, simulating a change that lands during
// planning — before snapshotOwnedSources captures its baseline.
type meddlingStore struct {
	hook        func()
	hookDone    bool
	getHook     func(name string)
	getHookDone bool
	writes      map[string]string
}

func (s *meddlingStore) Get(name string) (string, error) {
	if s.getHook != nil && !s.getHookDone {
		s.getHookDone = true
		s.getHook(name)
	}
	if value, ok := s.writes[name]; ok {
		return value, nil
	}
	return "", secrets.ErrNotFound
}

func (s *meddlingStore) Set(name, value string) error {
	if s.writes == nil {
		s.writes = map[string]string{}
	}
	s.writes[name] = value
	if s.hook != nil && !s.hookDone {
		s.hookDone = true
		s.hook()
	}
	return nil
}

const yamlFixtureBody = `# weft legacy yaml
default_command: watch

r2:
  bucket: weft              # results bucket
  access_key_id: AKIAYAML
  secret_access_key: yaml-secret

llm:
  provider: openrouter
  api_key: sk-or-yaml
`

func TestConflictingSourceValuesRefuseApplyAndChangeNothing(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	f.writeYAML(t, strings.Replace(yamlFixtureBody, "AKIAYAML", "AKIADIFFERENT", 1))
	before := readAll(t, f)

	// config.toml and config.yaml hold different values for r2.access_key_id:
	// both would map to r2-access-key-id, and the apply must refuse before
	// any store write instead of silently picking one.
	report, err := Run(applyOptions(f.options()))
	var collision *SourceCollisionError
	if !errors.As(err, &collision) {
		t.Fatalf("err = %v, want SourceCollisionError", err)
	}
	if !contains(collision.Names, "r2-access-key-id") {
		t.Fatalf("collision names = %v, want r2-access-key-id", collision.Names)
	}
	sawSources := map[string]bool{}
	for _, source := range collision.Sources["r2-access-key-id"] {
		sawSources[source] = true
	}
	if !sawSources["config.toml r2.access_key_id"] || !sawSources["config.yaml r2.access_key_id"] {
		t.Fatalf("collision provenance = %v, want both config sources", collision.Sources)
	}
	for _, text := range append([]string{err.Error()}, reportNoteText(report)...) {
		if strings.Contains(text, "AKIAYAML") || strings.Contains(text, "AKIADIFFERENT") {
			t.Fatalf("collision report carries a value: %q", text)
		}
	}
	if !report.Failed {
		t.Fatal("expected the run to report failure")
	}
	// Nothing was written and no source changed.
	if names, _ := secrets.List(); len(names) != 0 {
		t.Fatalf("refused apply stored secrets: %v", names)
	}
	after := readAll(t, f)
	for path, body := range before {
		if body != after[path] {
			t.Fatalf("%s changed during the refused apply", path)
		}
	}
}

func reportNoteText(report Report) []string {
	var out []string
	out = append(out, report.Notes...)
	for _, item := range report.Items {
		out = append(out, item.Detail, item.Err)
	}
	return out
}

func TestEqualDuplicateSourcesCoalesceAndMigrateIdempotently(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	// Both config formats carry identical values for every overlapping
	// credential field, so every duplicate name coalesces instead of
	// colliding.
	f.writeYAML(t, strings.NewReplacer(
		"AKIAYAML", "AKIALAUNCHER",
		"yaml-secret", "launcher-secret",
		"sk-or-yaml", "sk-or-legacy",
	).Replace(yamlFixtureBody))

	report, err := Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if report.Failed {
		t.Fatalf("apply failed: %+v", report.Items)
	}
	got, err := secrets.Get("r2-access-key-id")
	if err != nil || got != "AKIALAUNCHER" {
		t.Fatalf("r2-access-key-id = %q, %v; want the coalesced value", got, err)
	}
	for _, path := range []string{f.configPath, f.yamlPath} {
		body := read(t, path)
		if strings.Contains(body, "AKIA") {
			t.Fatalf("%s still holds plaintext:\n%s", path, body)
		}
		if !strings.Contains(body, "secret:r2-access-key-id") {
			t.Fatalf("%s missing the reference:\n%s", path, body)
		}
	}
	// The YAML file kept its comments and unrelated keys.
	yamlBody := read(t, f.yamlPath)
	for _, want := range []string{"# weft legacy yaml", "default_command: watch", "bucket: weft              # results bucket"} {
		if !strings.Contains(yamlBody, want) {
			t.Fatalf("config.yaml lost %q:\n%s", want, yamlBody)
		}
	}

	// Re-running finds nothing to do and rewrites nothing.
	first := readAll(t, f)
	second, err := Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if second.Failed || len(second.Items) != 0 {
		t.Fatalf("second apply found work: %+v", second.Items)
	}
	secondState := readAll(t, f)
	for path, body := range first {
		if body != secondState[path] {
			t.Fatalf("%s changed on the idempotent re-run", path)
		}
	}
}

func TestSourceChangedSinceInventoryIsNotOverwritten(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	store := &meddlingStore{hook: func() {
		// Simulate another process rotating the plaintext while the
		// migration runs, after inventory and after the store write.
		changed := strings.Replace(configFixtureBody, "AKIALAUNCHER", "AKIAROTATED", 1)
		if err := os.WriteFile(f.configPath, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !report.Failed {
		t.Fatalf("expected the rewrite to fail visibly: %+v", report.Items)
	}
	// The rotated plaintext survives: the rewrite must not clobber the newer
	// value with a reference to the inventoried one.
	body := read(t, f.configPath)
	if !strings.Contains(body, "AKIAROTATED") {
		t.Fatalf("rewrite clobbered a source changed since inventory:\n%s", body)
	}
	found := false
	for _, item := range report.Items {
		if item.Outcome == "failed" && strings.Contains(item.Err, "changed since") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no named changed-source failure: %+v", report.Items)
	}
}

func TestVastKeyFileChangedSinceStoreIsLeftInPlace(t *testing.T) {
	f := newFixture(t, "", "", "", "vast-key-1", "")
	store := &meddlingStore{hook: func() {
		// The key rotates in the file after it was stored and read back.
		if err := os.WriteFile(f.vastKey, []byte("vast-key-2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !report.Failed {
		t.Fatalf("expected failure for the changed key file: %+v", report.Items)
	}
	if got := read(t, f.vastKey); got != "vast-key-2\n" {
		t.Fatalf("vast key file content = %q, want the newer value left in place", got)
	}
	for _, item := range report.Items {
		if item.Action == "remove-source" && item.Outcome == "failed" && strings.Contains(item.Err, "changed since") {
			return
		}
	}
	t.Fatalf("no failed remove-source step reported: %+v", report.Items)
}

// A rotation that lands while planning is still running — before the pre-write
// snapshot exists — must not be deleted: the baseline then already holds the
// newer value, so only the inventoried-value comparison protects it.
func TestVastKeyFileRotatedDuringPlanningIsLeftInPlace(t *testing.T) {
	f := newFixture(t, "", "", "", "vast-key-1", "")
	store := &meddlingStore{getHook: func(name string) {
		// The key rotates in the file while the migration is still planning
		// (store.Get to compare), before snapshotOwnedSources runs.
		if err := os.WriteFile(f.vastKey, []byte("vast-key-2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !report.Failed {
		t.Fatalf("expected failure for the key file rotated during planning: %+v", report.Items)
	}
	if got := read(t, f.vastKey); got != "vast-key-2\n" {
		t.Fatalf("vast key file content = %q, want the rotated value left in place", got)
	}
	if got := store.writes["vast"]; got != "vast-key-1" {
		t.Fatalf("stored value = %q, want the inventoried value", got)
	}
	removed := false
	namedFailure := false
	for _, item := range report.Items {
		if item.Action != "remove-source" {
			continue
		}
		if item.Outcome == "ok" {
			removed = true
		}
		if item.Outcome == "failed" && strings.Contains(item.Err, "changed since the value was inventoried") {
			namedFailure = true
		}
	}
	if removed || !namedFailure {
		t.Fatalf("remove-source outcome wrong: removed=%v namedFailure=%v items=%+v", removed, namedFailure, report.Items)
	}
}

func TestVastKeyFileUnreadableBeforeRemovalFailsWithoutDeleting(t *testing.T) {
	f := newFixture(t, "", "", "", "vast-key-1", "")
	store := &meddlingStore{hook: func() {
		// The file becomes unreadable (here: replaced by a directory) after
		// the store phase; an unknown read state is not permission to delete.
		if err := os.Remove(f.vastKey); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(f.vastKey, 0o700); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !report.Failed {
		t.Fatalf("expected failure for the unreadable key file: %+v", report.Items)
	}
	info, err := os.Stat(f.vastKey)
	if err != nil || !info.IsDir() {
		t.Fatalf("vast key path changed: %v", err)
	}
	for _, item := range report.Items {
		if item.Action == "remove-source" && item.Outcome == "failed" && strings.Contains(item.Err, "cannot verify source before removal") {
			return
		}
	}
	t.Fatalf("no cannot-verify failure reported: %+v", report.Items)
}

// Migrated TOML lines keep the trailing spacing and inline comment that
// followed the closing string token; a '#' inside the quoted source value is
// value text, not a comment delimiter, and escaped quotes still close the
// string at the right token.
func TestApplyPreservesTOMLInlineCommentsAndHashValues(t *testing.T) {
	body := `# weft config
default_command = "list"

[r2]
account_id = "acct"
bucket = "weft"
access_key_id = "AKIA#NOTCOMMENT"    # rotated 2024-05
secret_access_key = 'lit-secret # not a comment'   # trailing note
unrelated = "keep me"

[llm]
provider = "openrouter"
api_key = "sk\"quoted\"key"   # inline note
`
	f := newFixture(t, body, "", "", "", "")
	useTestStore(t, f)
	report, err := Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if report.Failed {
		t.Fatalf("apply failed: %+v", report.Items)
	}

	output := read(t, f.configPath)
	for _, want := range []string{
		`access_key_id = "secret:r2-access-key-id"    # rotated 2024-05`,
		`secret_access_key = "secret:r2-secret-access-key"   # trailing note`,
		`api_key = "secret:llm-api-key"   # inline note`,
		`unrelated = "keep me"`,
		`bucket = "weft"`,
		`# weft config`,
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("migrated config missing %q:\n%s", want, output)
		}
	}
	for _, leaked := range []string{"AKIA#NOTCOMMENT", "lit-secret", `sk\"quoted\"key`} {
		if strings.Contains(output, leaked) {
			t.Fatalf("migrated config still holds plaintext %q:\n%s", leaked, output)
		}
	}

	// The stored values are the parsed source values, hash included.
	for name, want := range map[string]string{
		"r2-access-key-id":     "AKIA#NOTCOMMENT",
		"r2-secret-access-key": "lit-secret # not a comment",
		"llm-api-key":          `sk"quoted"key`,
	} {
		got, err := secrets.Get(name)
		if err != nil || got != want {
			t.Fatalf("secret %s = %q, %v; want %q", name, got, err, want)
		}
	}
	assertConfigReferencesLoad(t, f.configPath)
}

func TestApplyMigratesLegacyYAMLConfigAlone(t *testing.T) {
	f := newFixture(t, "", "", "", "", "")
	f.writeYAML(t, yamlFixtureBody)
	info, err := os.Stat(f.yamlPath)
	if err != nil {
		t.Fatal(err)
	}
	wantMode := info.Mode().Perm()

	report, err := Run(applyOptions(f.options()))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if report.Failed {
		t.Fatalf("apply failed: %+v", report.Items)
	}
	for name, want := range map[string]string{
		"r2-access-key-id":     "AKIAYAML",
		"r2-secret-access-key": "yaml-secret",
		"llm-api-key":          "sk-or-yaml",
	} {
		got, err := secrets.Get(name)
		if err != nil || got != want {
			t.Fatalf("secret %s = %q, %v; want %q", name, got, err, want)
		}
	}
	body := read(t, f.yamlPath)
	if strings.Contains(body, "AKIAYAML") || strings.Contains(body, "sk-or-yaml") {
		t.Fatalf("config.yaml still holds plaintext:\n%s", body)
	}
	for _, want := range []string{
		`access_key_id: "secret:r2-access-key-id"`,
		`secret_access_key: "secret:r2-secret-access-key"`,
		`api_key: "secret:llm-api-key"`,
		"# weft legacy yaml",
		"default_command: watch",
		"bucket: weft              # results bucket",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("config.yaml missing %q:\n%s", want, body)
		}
	}
	info, err = os.Stat(f.yamlPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != wantMode {
		t.Fatalf("config.yaml mode = %v, want %v", got, wantMode)
	}
	// The rewritten YAML still loads as config and carries the references.
	assertYAMLReferencesLoad(t, f.yamlPath)
}

func TestYAMLScalarValueChangedExternallyFailsClosed(t *testing.T) {
	f := newFixture(t, "", "", "", "", "")
	f.writeYAML(t, yamlFixtureBody)
	store := &meddlingStore{hook: func() {
		changed := strings.Replace(yamlFixtureBody, "AKIAYAML", "AKIAOTHER", 1)
		if err := os.WriteFile(f.yamlPath, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	report, err := Run(applyOptions(opts))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !report.Failed {
		t.Fatalf("expected a visible failure: %+v", report.Items)
	}
	if got := read(t, f.yamlPath); !strings.Contains(got, "AKIAOTHER") {
		t.Fatalf("YAML rewrite clobbered a changed value:\n%s", got)
	}
}

// assertConfigReferencesLoad reuses the config package's public Load through
// a scoped path override.
func assertConfigReferencesLoad(t *testing.T, path string) {
	t.Helper()
	refs, err := ScanConfigReferences(path)
	if err != nil {
		t.Fatalf("scan migrated config: %v", err)
	}
	if len(refs) == 0 {
		t.Fatal("migrated config has no references")
	}
}

// assertYAMLReferencesLoad loads the migrated YAML through config.Load with
// the same TOML-absent fallback the live config uses.
func assertYAMLReferencesLoad(t *testing.T, path string) {
	t.Helper()
	tomlPath := filepath.Join(filepath.Dir(path), "config-absent-under-test.toml")
	restore := config.SetConfigPathsForTesting(tomlPath, path)
	defer restore()
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load migrated config.yaml: %v", err)
	}
	r2 := cfg.R2Settings()
	if r2.AccessKeyID != "secret:r2-access-key-id" || r2.SecretAccessKey != "secret:r2-secret-access-key" {
		t.Fatalf("loaded r2 settings = %+v, want the references", r2)
	}
	if cfg.LLM.APIKey != "secret:llm-api-key" {
		t.Fatalf("loaded llm.api_key = %q, want the reference", cfg.LLM.APIKey)
	}
}

func TestConflictingExternalSourcesRefuseBeforeAnyMutation(t *testing.T) {
	f := newFixture(t, "", "", "", "", "")
	first, second := filepath.Join(f.dir, "external-one"), filepath.Join(f.dir, "external-two")
	for path, value := range map[string]string{first: "vast-key-one", second: "vast-key-two"} {
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	opts := f.options()
	opts.ExternalVastKeyPaths = []string{first, second}
	opts.Apply = true
	report, err := Run(opts)
	if err == nil || !report.Failed {
		t.Fatalf("conflicting sources must refuse: report=%+v err=%v", report, err)
	}
	for path, want := range map[string]string{first: "vast-key-one", second: "vast-key-two"} {
		got, readErr := os.ReadFile(path)
		if readErr != nil || string(got) != want {
			t.Fatalf("source %s changed: %q, %v", path, got, readErr)
		}
	}
	if _, err := os.Stat(f.storePath); !os.IsNotExist(err) {
		t.Fatalf("store mutated before collision refusal: %v", err)
	}
}

func TestEqualExternalSourcesCoalesceAndRemainImportOnly(t *testing.T) {
	f := newFixture(t, "", "", "", "", "")
	first, second := filepath.Join(f.dir, "external-one"), filepath.Join(f.dir, "external-two")
	for _, path := range []string{first, second} {
		if err := os.WriteFile(path, []byte("same-vast-key"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	opts := f.options()
	opts.ExternalVastKeyPaths = []string{first, second}
	opts.Apply = true
	report, err := Run(opts)
	if err != nil || report.Failed {
		t.Fatalf("equal sources migrate: %+v %v", report, err)
	}
	report, err = Run(opts)
	if err != nil || report.Failed {
		t.Fatalf("repeat migration: %+v %v", report, err)
	}
	for _, path := range []string{first, second} {
		got, err := os.ReadFile(path)
		if err != nil || string(got) != "same-vast-key" {
			t.Fatalf("external source modified: %s %v", got, err)
		}
	}
}

func TestMigrationLeavesConcurrentUnrelatedConfigEditUntouched(t *testing.T) {
	f := newFixture(t, configFixtureBody, "", "", "", "")
	store := &meddlingStore{hook: func() {
		changed := strings.Replace(configFixtureBody, `default_command = "list"`, `default_command = "watch"`, 1)
		if err := os.WriteFile(f.configPath, []byte(changed), 0o600); err != nil {
			t.Fatal(err)
		}
	}}
	opts := f.options()
	opts.Store = store
	opts.Apply = true
	report, err := Run(opts)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Failed {
		t.Fatalf("concurrent unrelated change was not detected: %+v", report.Items)
	}
	got := read(t, f.configPath)
	if !strings.Contains(got, `default_command = "watch"`) || !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("concurrent edit or original credential overwritten: %s", got)
	}
}

func TestSourceCollisionCannotBeResolvedByExistingStorePolicy(t *testing.T) {
	for _, policy := range []string{"keep", "overwrite"} {
		t.Run(policy, func(t *testing.T) {
			f := newFixture(t, configFixtureBody, "", "", "", "")
			f.writeYAML(t, strings.Replace(yamlFixtureBody, "AKIAYAML", "AKIADIFFERENT", 1))
			if err := secrets.Set("r2-access-key-id", "preexisting-value"); err != nil {
				t.Fatal(err)
			}
			before := readAll(t, f)
			opts := f.options()
			opts.Apply = true
			opts.Conflict = policy
			report, err := Run(opts)
			var collision *SourceCollisionError
			if !errors.As(err, &collision) || !report.Failed {
				t.Fatalf("policy %s allowed ambiguous inputs: %+v %v", policy, report, err)
			}
			got, err := secrets.Get("r2-access-key-id")
			if err != nil || got != "preexisting-value" {
				t.Fatalf("store changed: %q, %v", got, err)
			}
			after := readAll(t, f)
			for path, content := range before {
				if after[path] != content {
					t.Fatalf("source %s changed under %s", path, policy)
				}
			}
		})
	}
}
