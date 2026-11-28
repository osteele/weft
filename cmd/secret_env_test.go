package cmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

func useCommandSecretStore(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", filepath.Join(t.TempDir(), "state"))
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
}

func TestApplySecretEnvAutoHFTokenForHFInputs(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "token-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, imports, err := applySecretEnv(nil, []string{"hf:meta-llama/Llama-3-8B"}, false, "", nil)
	if err != nil {
		t.Fatalf("applySecretEnv: %v", err)
	}
	if len(got) != 1 || got[0] != "HF_TOKEN=secret:hf" || len(imports) != 0 {
		t.Fatalf("env/imports = %v/%v, want HF_TOKEN=secret:hf and no imports", got, imports)
	}
}
func TestApplySecretEnvAutoHFTokenForHFFileInputs(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "token-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, imports, err := applySecretEnv(nil, []string{"hf-file:meta-llama/Llama-3-8B@0123456789abcdef0123456789abcdef01234567/config.json"}, false, "", nil)
	if err != nil {
		t.Fatalf("applySecretEnv: %v", err)
	}
	if len(got) != 1 || got[0] != "HF_TOKEN=secret:hf" || len(imports) != 0 {
		t.Fatalf("env/imports = %v/%v, want HF_TOKEN=secret:hf and no imports", got, imports)
	}
}

func TestApplySecretEnvHFTokenFromEnvReturnsPendingImport(t *testing.T) {
	useCommandSecretStore(t)
	t.Setenv("LOCAL_HF_TOKEN", "token-from-env")
	if err := secrets.Set("hf", "old-token"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read stored secrets: %v", err)
	}
	got, imports, err := applySecretEnv(nil, nil, false, "env:LOCAL_HF_TOKEN", nil)
	if err != nil {
		t.Fatalf("applySecretEnv: %v", err)
	}
	if len(got) != 1 || got[0] != "HF_TOKEN=secret:hf" {
		t.Fatalf("env = %v, want HF_TOKEN=secret:hf", got)
	}
	if len(imports) != 1 || imports[0] != (pendingSecretImport{Name: "hf", Value: "token-from-env"}) {
		t.Fatalf("pending imports = %#v, want hf import", imports)
	}
	afterResolve, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read stored secrets after resolution: %v", err)
	}
	if string(afterResolve) != string(before) {
		t.Fatalf("stored secret bytes changed during resolution: before %q, after %q", before, afterResolve)
	}
	if _, err := importSecretBatch(imports); err != nil {
		t.Fatalf("commit imports: %v", err)
	}
	value, err := secrets.Get("hf")
	if err != nil || value != "token-from-env" {
		t.Fatalf("stored hf = %q, err %v; want token-from-env", value, err)
	}
}

func TestApplySecretEnvGenericEnvReferenceReturnsPendingImport(t *testing.T) {
	useCommandSecretStore(t)
	t.Setenv("LOCAL_API_KEY", "key-from-env")
	if err := secrets.Set("api_key", "old-key"); err != nil {
		t.Fatalf("seed api_key: %v", err)
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read stored secrets: %v", err)
	}
	got, imports, err := applySecretEnv(nil, nil, false, "", []string{"API_KEY=env:LOCAL_API_KEY"})
	if err != nil {
		t.Fatalf("applySecretEnv: %v", err)
	}
	if len(got) != 1 || got[0] != "API_KEY=secret:api_key" {
		t.Fatalf("env = %v, want API_KEY=secret:api_key", got)
	}
	if len(imports) != 1 || imports[0] != (pendingSecretImport{Name: "api_key", Value: "key-from-env"}) {
		t.Fatalf("pending imports = %#v, want api_key import", imports)
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read stored secrets after attachment: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("stored secret bytes changed during resolution: before %q, after %q", before, after)
	}
	if _, err := importSecretBatch(imports); err != nil {
		t.Fatalf("commit imports: %v", err)
	}
	value, err := secrets.Get("api_key")
	if err != nil || value != "key-from-env" {
		t.Fatalf("stored api_key = %q, err %v; want key-from-env", value, err)
	}
}

func TestAdmitWithSecretImportsRestoresOnAdmissionFailure(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "old"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store: %v", err)
	}

	_, err = admitWithSecretImports([]pendingSecretImport{
		{Name: "hf", Value: "new"},
		{Name: "fresh", Value: "new-fresh"},
	}, func() error {
		return errors.New("injected admission failure")
	})
	if err == nil {
		t.Fatal("admission succeeded, want injected failure")
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store after rollback: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("store changed after failed admission: before %q, after %q", before, after)
	}
	value, err := secrets.Get("hf")
	if err != nil || value != "old" {
		t.Fatalf("hf after rollback = %q, %v; want old", value, err)
	}
	if _, err := secrets.Get("fresh"); !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("fresh after rollback error = %v, want not found", err)
	}
}

func TestSecretImportRollbackPreservesConcurrentUpdate(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "previous-value"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}
	rollback, err := importSecretBatch([]pendingSecretImport{{Name: "hf", Value: "batch-value"}})
	if err != nil {
		t.Fatalf("import batch: %v", err)
	}
	if err := secrets.Set("hf", "concurrent-value"); err != nil {
		t.Fatalf("write concurrent value: %v", err)
	}

	oldStderr := os.Stderr
	warningReader, warningWriter, err := os.Pipe()
	if err != nil {
		t.Fatalf("create warning pipe: %v", err)
	}
	os.Stderr = warningWriter
	rollbackErr := rollback()
	_ = warningWriter.Close()
	os.Stderr = oldStderr
	warning, readErr := io.ReadAll(warningReader)
	_ = warningReader.Close()
	if readErr != nil {
		t.Fatalf("read rollback warning: %v", readErr)
	}
	if rollbackErr != nil {
		t.Fatalf("rollback: %v", rollbackErr)
	}
	if got, err := secrets.Get("hf"); err != nil || got != "concurrent-value" {
		t.Fatalf("hf after rollback = %q, %v; want concurrent value", got, err)
	}
	if !strings.Contains(string(warning), `"hf"`) {
		t.Fatalf("rollback warning = %q, want alias hf", warning)
	}
	for _, secretValue := range []string{"previous-value", "batch-value", "concurrent-value"} {
		if strings.Contains(string(warning), secretValue) {
			t.Fatalf("rollback warning leaked a secret value: %q", warning)
		}
	}
}

func TestSecretImportLockTimeoutAndNoImportBypass(t *testing.T) {
	useCommandSecretStore(t)
	held, err := acquireSecretStoreLockFor(time.Second)
	if err != nil {
		t.Fatalf("acquire secret import lock: %v", err)
	}
	defer held.Close()

	if _, err := acquireSecretStoreLockFor(25 * time.Millisecond); err == nil || !strings.Contains(err.Error(), "another weft process is writing secrets") {
		t.Fatalf("contended lock error = %v, want bounded contention error", err)
	}
	called := false
	txn, err := admitWithSecretImportsUsingTimeout(nil, func() error {
		called = true
		return nil
	}, 25*time.Millisecond)
	if err != nil {
		t.Fatalf("admission without env imports blocked on lock: %v", err)
	}
	if !called {
		t.Fatal("admission callback was not called without env imports")
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("commit no-import transaction: %v", err)
	}
}

// Submissions that share a secret store must share its import lock even when
// their state directories differ; otherwise one rollback can undo another's
// admitted import.
func TestSecretImportLockFollowsSecretStoreNotStateDir(t *testing.T) {
	useCommandSecretStore(t)
	held, err := acquireSecretStoreLockFor(time.Second)
	if err != nil {
		t.Fatalf("acquire secret import lock: %v", err)
	}
	defer held.Close()

	t.Setenv("XDG_STATE_HOME", filepath.Join(t.TempDir(), "other-state"))
	if _, err := acquireSecretStoreLockFor(25 * time.Millisecond); err == nil || !strings.Contains(err.Error(), "another weft process is writing secrets") {
		t.Fatalf("same store, different state dir: lock error = %v, want contention", err)
	}

	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	other, err := acquireSecretStoreLockFor(25 * time.Millisecond)
	if err != nil {
		t.Fatalf("a different store must not wait on this store's lock: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("release other store lock: %v", err)
	}
}

// weft secret set must wait for an admission holding the store lock: a set
// that slipped in between import and rollback would be undone by it.
func TestSecretSetWaitsForStoreLock(t *testing.T) {
	useCommandSecretStore(t)
	held, err := acquireSecretStoreLockFor(time.Second)
	if err != nil {
		t.Fatalf("acquire secret store lock: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		cmd := &cobra.Command{}
		cmd.SetOut(io.Discard)
		done <- secretSetCmd.RunE(cmd, []string{"hf", "explicit-value"})
	}()
	select {
	case err := <-done:
		held.Close()
		t.Fatalf("secret set finished while the store lock was held: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if _, err := secrets.Get("hf"); !errors.Is(err, secrets.ErrNotFound) {
		held.Close()
		t.Fatalf("secret set wrote while the store lock was held: %v", err)
	}
	if err := held.Close(); err != nil {
		t.Fatalf("release secret store lock: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("secret set: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("secret set did not proceed after the store lock was released")
	}
	if got, err := secrets.Get("hf"); err != nil || got != "explicit-value" {
		t.Fatalf("hf = %q, %v; want explicit-value", got, err)
	}
}

// Two env sources for one alias: identical values import once, different
// values are refused, since every env var naming the alias reads one value.
func TestApplySecretEnvCoalescesOrRefusesSharedAlias(t *testing.T) {
	useCommandSecretStore(t)
	t.Setenv("WEFT_TEST_HF_A", "token-a")
	t.Setenv("WEFT_TEST_HF_A2", "token-a")
	t.Setenv("WEFT_TEST_HF_B", "token-b")

	_, imports, err := applySecretEnv(nil, nil, false, "env:WEFT_TEST_HF_A2", []string{"HF=env:WEFT_TEST_HF_A"})
	if err != nil {
		t.Fatalf("identical values for alias hf: %v", err)
	}
	if len(imports) != 1 || imports[0].Name != "hf" || imports[0].Value != "token-a" {
		t.Fatalf("imports = %+v, want one hf import", imports)
	}

	_, _, err = applySecretEnv(nil, nil, false, "env:WEFT_TEST_HF_B", []string{"HF=env:WEFT_TEST_HF_A"})
	if err == nil || !strings.Contains(err.Error(), `same alias "hf"`) {
		t.Fatalf("different values for alias hf: err = %v, want refusal", err)
	}
	if _, err := secrets.Get("hf"); !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("refused submission touched the store: %v", err)
	}
}

func TestSecretImportLockSerializesAdmissionAndRollback(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "old-value"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}

	firstInAdmission := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()
	firstDone := make(chan error, 1)
	go func() {
		_, err := admitWithSecretImportsUsingTimeout([]pendingSecretImport{{Name: "hf", Value: "same-new-value"}}, func() error {
			close(firstInAdmission)
			<-releaseFirst
			return errors.New("first admission rejected")
		}, time.Second)
		firstDone <- err
	}()
	select {
	case <-firstInAdmission:
	case <-time.After(2 * time.Second):
		t.Fatal("first submission did not reach admission")
	}

	secondInAdmission := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		txn, err := admitWithSecretImportsUsingTimeout([]pendingSecretImport{{Name: "hf", Value: "same-new-value"}}, func() error {
			close(secondInAdmission)
			return nil
		}, time.Second)
		if err == nil {
			err = txn.Commit()
		}
		secondDone <- err
	}()

	select {
	case <-secondInAdmission:
		release()
		<-firstDone
		<-secondDone
		t.Fatal("second admission entered while first import transaction held the lock")
	case err := <-secondDone:
		release()
		<-firstDone
		t.Fatalf("second submission finished before first rollback: %v", err)
	case <-time.After(75 * time.Millisecond):
	}

	release()
	select {
	case err := <-firstDone:
		if err == nil {
			t.Fatal("first admission succeeded, want rejection")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first rollback did not finish")
	}
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second admission: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second admission did not finish")
	}
	if got, err := secrets.Get("hf"); err != nil || got != "same-new-value" {
		t.Fatalf("hf after serialized submissions = %q, %v; want admitted second value", got, err)
	}
}

func TestImportSecretBatchRestoresEarlierWritesWhenLaterWriteFails(t *testing.T) {
	useCommandSecretStore(t)
	for name, value := range map[string]string{"first": "old-first", "second": "old-second"} {
		if err := secrets.Set(name, value); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store: %v", err)
	}
	setSecret := func(name, value string) error {
		if name == "second" && value == "new-second" {
			return errors.New("injected second write failure")
		}
		return secrets.Set(name, value)
	}
	_, err = importSecretBatchWithSetter([]pendingSecretImport{
		{Name: "first", Value: "new-first"},
		{Name: "second", Value: "new-second"},
	}, setSecret)
	if err == nil {
		t.Fatal("batch import succeeded, want injected write failure")
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store after rollback: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("store changed after failed batch: before %q, after %q", before, after)
	}
	for name, want := range map[string]string{"first": "old-first", "second": "old-second"} {
		got, err := secrets.Get(name)
		if err != nil || got != want {
			t.Fatalf("%s after rollback = %q, %v; want %q", name, got, err, want)
		}
	}
}

func TestImportSecretBatchValidatesAllAliasesBeforeWriting(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("first", "old-first"); err != nil {
		t.Fatalf("seed first: %v", err)
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store: %v", err)
	}
	_, err = importSecretBatch([]pendingSecretImport{
		{Name: "first", Value: "new-first"},
		{Name: "invalid alias", Value: "new-second"},
	})
	if err == nil {
		t.Fatal("batch import succeeded, want invalid alias error")
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store after validation: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("store changed before all aliases validated: before %q, after %q", before, after)
	}
}

func TestRejectEdgeSecretImportsWithoutWriting(t *testing.T) {
	useCommandSecretStore(t)
	if err := secrets.Set("hf", "old"); err != nil {
		t.Fatalf("seed hf: %v", err)
	}
	storePath := os.Getenv("WEFT_SECRET_STORE")
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store: %v", err)
	}
	err = rejectEdgeSecretImports([]pendingSecretImport{{Name: "hf", Value: "new"}})
	if err == nil {
		t.Fatal("edge env import accepted, want refusal")
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read secret store after refusal: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("store changed after edge refusal: before %q, after %q", before, after)
	}
}

func TestFormatEnvVarsForDisplayRedactsSecrets(t *testing.T) {
	got := formatEnvVarsForDisplay([]string{"HF_TOKEN=secret:hf", "FOO=bar"})
	want := "HF_TOKEN=<redacted>, FOO=bar"
	if got != want {
		t.Fatalf("display = %q, want %q", got, want)
	}
}

func TestApplySecretEnvUnreadableStoreFailsInsteadOfSkippingToken(t *testing.T) {
	// A store that cannot be read must not silently omit HF_TOKEN for an
	// hf-input job: the job would run without credentials and look like a
	// provider problem.
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	store := filepath.Join(t.TempDir(), "store-dir")
	if err := os.Mkdir(store, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEFT_SECRET_STORE", store)
	if _, _, err := applySecretEnv(nil, []string{"hf:meta-llama/Llama-3-8B"}, false, "", nil); err == nil {
		t.Fatal("expected an error for the unreadable store, not a silent token skip")
	}
}

func TestApplySecretEnvAbsentHFTokenReadsAsUnset(t *testing.T) {
	useCommandSecretStore(t)
	got, imports, err := applySecretEnv(nil, []string{"hf:meta-llama/Llama-3-8B"}, false, "", nil)
	if err != nil {
		t.Fatalf("applySecretEnv: %v", err)
	}
	if len(got) != 0 || len(imports) != 0 {
		t.Fatalf("env/imports = %v/%v, want no token when hf is confirmed absent", got, imports)
	}
}
