package cmd

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

func formatEnvVarsForDisplay(envVars []string) string {
	return strings.Join(secrets.RedactEnvVars(envVars), ", ")
}

func addSecretEnvFlags(cmd *cobra.Command, hfToken *bool, hfTokenFrom *string, secretVars *[]string) {
	cmd.Flags().BoolVar(hfToken, "hf-token", false, "Attach HF_TOKEN from the stored 'hf' secret")
	cmd.Flags().StringVar(hfTokenFrom, "hf-token-from", "", "Attach HF_TOKEN from secret:<name> or env:<name>")
	cmd.Flags().StringSliceVar(secretVars, "secret", nil, "Attach a secret env var (KEY=secret:<name> or KEY=env:<name>), can be repeated")
}

type pendingSecretImport struct {
	Name  string
	Value string
}

func applySecretEnv(envVars []string, inputs []string, hfToken bool, hfTokenFrom string, secretVars []string) ([]string, []pendingSecretImport, error) {
	resolved := append([]string(nil), envVars...)
	var imports []pendingSecretImport
	for _, spec := range secretVars {
		key, ref, ok := strings.Cut(spec, "=")
		if !ok || strings.TrimSpace(key) == "" || strings.TrimSpace(ref) == "" {
			return nil, nil, fmt.Errorf("--secret expects KEY=secret:<name> or KEY=env:<name>")
		}
		key = strings.TrimSpace(key)
		value, pending, err := secretEnvReference(key, strings.TrimSpace(ref))
		if err != nil {
			return nil, nil, fmt.Errorf("--secret %s: %w", key, err)
		}
		if pending != nil {
			if imports, err = addPendingSecretImport(imports, *pending); err != nil {
				return nil, nil, fmt.Errorf("--secret %s: %w", key, err)
			}
		}
		resolved = setEnvVarByKey(resolved, key, value)
	}
	if hfTokenFrom != "" {
		value, pending, err := hfTokenReference(hfTokenFrom)
		if err != nil {
			return nil, nil, fmt.Errorf("--hf-token-from: %w", err)
		}
		if pending != nil {
			if imports, err = addPendingSecretImport(imports, *pending); err != nil {
				return nil, nil, fmt.Errorf("--hf-token-from: %w", err)
			}
		}
		resolved = setEnvVarByKey(resolved, "HF_TOKEN", value)
		return resolved, imports, nil
	}
	if hfToken {
		value, pending, err := hfTokenReference("secret:hf")
		if err != nil {
			return nil, nil, fmt.Errorf("--hf-token: %w", err)
		}
		if pending != nil {
			if imports, err = addPendingSecretImport(imports, *pending); err != nil {
				return nil, nil, fmt.Errorf("--hf-token: %w", err)
			}
		}
		resolved = setEnvVarByKey(resolved, "HF_TOKEN", value)
		return resolved, imports, nil
	}
	if needsHFToken(inputs) && !hasEnvVarKey(resolved, "HF_TOKEN") {
		// Attach the stored token only when the store confirms it exists; an
		// unreadable store must not silently skip the token and send the job
		// out without credentials.
		_, err := secrets.Get("hf")
		switch {
		case err == nil:
			resolved = append(resolved, "HF_TOKEN=secret:hf")
		case errors.Is(err, secrets.ErrNotFound):
			// Nothing stored: the job proceeds and the HF download reports
			// the missing token itself.
		default:
			return nil, nil, fmt.Errorf("check stored hf token: %w", err)
		}
	}
	return resolved, imports, nil
}

// addPendingSecretImport keeps one import per alias. Every env var naming the
// alias reads the same stored value, so two different values for one alias
// would hand one of them the wrong credential; that is refused. A repeated
// identical import is dropped, so the batch writes each alias exactly once.
func addPendingSecretImport(imports []pendingSecretImport, pending pendingSecretImport) ([]pendingSecretImport, error) {
	for _, existing := range imports {
		if existing.Name != pending.Name {
			continue
		}
		if existing.Value != pending.Value {
			return nil, fmt.Errorf("env-sourced secrets import different values into the same alias %q", pending.Name)
		}
		return imports, nil
	}
	return append(imports, pending), nil
}

type storedSecretSnapshot struct {
	name    string
	value   string
	written string
	present bool
}

func importSecretBatch(imports []pendingSecretImport) (func() error, error) {
	return importSecretBatchWithSetter(imports, secrets.Set)
}

// importSecretBatchWithSetter writes each alias once; snapshots, rollback and
// the written-value comparison all assume one import per alias, which
// addPendingSecretImport guarantees and this checks.
func importSecretBatchWithSetter(imports []pendingSecretImport, setSecret func(string, string) error) (func() error, error) {
	seen := make(map[string]bool, len(imports))
	for _, pending := range imports {
		if err := secrets.ValidateName(pending.Name); err != nil {
			return nil, fmt.Errorf("invalid env-sourced secret alias: %w", err)
		}
		if pending.Value == "" {
			return nil, fmt.Errorf("env-sourced secret %q is empty", pending.Name)
		}
		if seen[pending.Name] {
			return nil, fmt.Errorf("env-sourced secret alias %q is imported more than once", pending.Name)
		}
		seen[pending.Name] = true
	}

	snapshots := make([]storedSecretSnapshot, 0, len(imports))
	for _, pending := range imports {
		snapshot := storedSecretSnapshot{name: pending.Name, written: pending.Value}
		value, err := secrets.Get(pending.Name)
		switch {
		case err == nil:
			snapshot.value = value
			snapshot.present = true
		case errors.Is(err, secrets.ErrNotFound):
		default:
			return nil, fmt.Errorf("read prior secret %q: %w", pending.Name, err)
		}
		snapshots = append(snapshots, snapshot)
	}

	attempted := 0
	rollback := func() error {
		var rollbackErrs []error
		for i := attempted - 1; i >= 0; i-- {
			snapshot := snapshots[i]
			current, err := secrets.Get(snapshot.name)
			if err != nil && !errors.Is(err, secrets.ErrNotFound) {
				fmt.Fprintf(os.Stderr, "warning: skipped env-sourced secret rollback for %q because its current value could not be checked\n", snapshot.name)
				rollbackErrs = append(rollbackErrs, fmt.Errorf("check current secret %q before rollback: %w", snapshot.name, err))
				continue
			}
			if err == nil && current != snapshot.written {
				fmt.Fprintf(os.Stderr, "warning: skipped env-sourced secret rollback for %q because its current value differs from this import\n", snapshot.name)
				continue
			}
			if errors.Is(err, secrets.ErrNotFound) {
				if !snapshot.present {
					continue
				}
				fmt.Fprintf(os.Stderr, "warning: skipped env-sourced secret rollback for %q because its current value differs from this import\n", snapshot.name)
				continue
			}
			if snapshot.present {
				if err := setSecret(snapshot.name, snapshot.value); err != nil {
					rollbackErrs = append(rollbackErrs, fmt.Errorf("restore secret %q: %w", snapshot.name, err))
				}
			} else if err := secrets.Remove(snapshot.name); err != nil {
				rollbackErrs = append(rollbackErrs, fmt.Errorf("remove newly created secret %q: %w", snapshot.name, err))
			}
		}
		return errors.Join(rollbackErrs...)
	}

	for i, pending := range imports {
		attempted = i + 1
		if err := setSecret(pending.Name, pending.Value); err != nil {
			return nil, errors.Join(
				fmt.Errorf("store env-sourced secret %q: %w", pending.Name, err),
				rollback(),
			)
		}
	}
	return rollback, nil
}

// secretImportTransaction keeps the cross-process lock until admission is
// committed or its import is compensated.
type secretImportTransaction struct {
	rollback func() error
	lock     *secretStoreLock
	done     bool
}

func (tx *secretImportTransaction) Commit() error {
	if tx == nil || tx.done {
		return nil
	}
	tx.done = true
	return tx.lock.Close()
}

func (tx *secretImportTransaction) Rollback() error {
	if tx == nil || tx.done {
		return nil
	}
	tx.done = true
	rollbackErr := tx.rollback()
	closeErr := tx.lock.Close()
	return errors.Join(rollbackErr, closeErr)
}

// admitWithSecretImports keeps the lock from the initial snapshot until the
// caller commits the admitted job or rolls the imports back.
func admitWithSecretImports(imports []pendingSecretImport, admit func() error) (*secretImportTransaction, error) {
	return admitWithSecretImportsUsingTimeout(imports, admit, secretStoreLockTimeout)
}

func admitWithSecretImportsUsingTimeout(imports []pendingSecretImport, admit func() error, timeout time.Duration) (*secretImportTransaction, error) {
	var lock *secretStoreLock
	var err error
	if len(imports) > 0 {
		lock, err = acquireSecretStoreLockFor(timeout)
		if err != nil {
			return nil, err
		}
	}
	rollback, err := importSecretBatchWithSetter(imports, secrets.Set)
	if err != nil {
		if closeErr := lock.Close(); closeErr != nil {
			return nil, errors.Join(err, fmt.Errorf("release secret import lock: %w", closeErr))
		}
		return nil, err
	}
	if err := admit(); err != nil {
		rollbackErr := rollback()
		closeErr := lock.Close()
		if rollbackErr != nil || closeErr != nil {
			return nil, errors.Join(err, fmt.Errorf("restore env-sourced secrets after admission failure: %w", errors.Join(rollbackErr, closeErr)))
		}
		return nil, err
	}
	return &secretImportTransaction{rollback: rollback, lock: lock}, nil
}

func rejectEdgeSecretImports(imports []pendingSecretImport) error {
	if len(imports) == 0 {
		return nil
	}
	name := imports[0].Name
	return fmt.Errorf("env-sourced secrets are not supported for edge submissions; store the secret on the hub with 'weft secret set %s' and pass secret:%s", name, name)
}

// storedSecretRef validates that name exists in the store and returns the
// reference. An unreadable store is a distinct error: reporting it as "not
// found" would send the user off to set a secret they already have.
func storedSecretRef(name string) (string, error) {
	if _, err := secrets.Get(name); err != nil {
		if errors.Is(err, secrets.ErrNotFound) {
			return "", fmt.Errorf("secret %q not found; run 'weft secret set %s' first", name, name)
		}
		return "", err
	}
	return secrets.RefPrefix + name, nil
}

func hfTokenReference(ref string) (string, *pendingSecretImport, error) {
	switch {
	case ref == "":
		return "secret:hf", nil, nil
	case strings.HasPrefix(ref, "secret:"):
		value, err := storedSecretRef(strings.TrimPrefix(ref, "secret:"))
		return value, nil, err
	case strings.HasPrefix(ref, "env:"):
		envName := strings.TrimPrefix(ref, "env:")
		value, ok := os.LookupEnv(envName)
		if !ok || value == "" {
			return "", nil, fmt.Errorf("environment variable %s is empty or unset", envName)
		}
		return "secret:hf", &pendingSecretImport{Name: "hf", Value: value}, nil
	default:
		return "", nil, fmt.Errorf("expected secret:<name> or env:<name>")
	}
}

func secretEnvReference(key, ref string) (string, *pendingSecretImport, error) {
	switch {
	case strings.HasPrefix(ref, "secret:"):
		stored, err := storedSecretRef(strings.TrimPrefix(ref, "secret:"))
		return stored, nil, err
	case strings.HasPrefix(ref, "env:"):
		envName := strings.TrimPrefix(ref, "env:")
		value, ok := os.LookupEnv(envName)
		if !ok || value == "" {
			return "", nil, fmt.Errorf("environment variable %s is empty or unset", envName)
		}
		name := strings.ToLower(key)
		return "secret:" + name, &pendingSecretImport{Name: name, Value: value}, nil
	default:
		return "", nil, fmt.Errorf("expected secret:<name> or env:<name>")
	}
}

func needsHFToken(inputs []string) bool {
	for _, input := range inputs {
		if strings.HasPrefix(input, "hf:") || strings.HasPrefix(input, "hf-dataset:") || strings.HasPrefix(input, "hf-file:") {
			return true
		}
	}
	return false
}

func hasEnvVarKey(envVars []string, key string) bool {
	prefix := key + "="
	for _, ev := range envVars {
		if strings.HasPrefix(ev, prefix) {
			return true
		}
	}
	return false
}

func setEnvVarByKey(envVars []string, key, value string) []string {
	prefix := key + "="
	next := append([]string(nil), envVars...)
	for i, ev := range next {
		if strings.HasPrefix(ev, prefix) {
			next[i] = prefix + value
			return next
		}
	}
	return append(next, prefix+value)
}
