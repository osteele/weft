package cmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/sysload"
	toml "github.com/pelletier/go-toml"
	"github.com/spf13/cobra"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const defaultSubmitHookTimeout = 60

var hooksCmd = &cobra.Command{Use: "hooks", Short: "Manage pre-submit hooks"}
var hooksInstallCmd = &cobra.Command{
	Use: "install", Short: "Install default pre-submit hooks",
	Args: cobra.NoArgs,
}
var hooksInstallPythonCmd = &cobra.Command{
	Use: "python", Short: "Install default Python pre-submit checks",
	Args: cobra.NoArgs, RunE: installPythonHooks,
}
var hooksListCmd = &cobra.Command{
	Use: "list", Short: "List configured pre-submit hooks",
	Args: cobra.NoArgs, RunE: listSubmitHooks,
}

func init() {
	hooksInstallCmd.AddCommand(hooksInstallPythonCmd)
	hooksCmd.AddCommand(hooksInstallCmd, hooksListCmd)
	rootCmd.AddCommand(hooksCmd)
}

var submitHookLoadAvg1 = sysload.LoadAvg1
var submitHookCPUCount = runtime.NumCPU

// submitHookBudget stretches an idle-machine hook budget by the load per CPU
// (see sysload.BudgetFactor). An unknown load or CPU count leaves it unscaled.
func submitHookBudget(idleSeconds int, load float64, cpus int) time.Duration {
	if idleSeconds <= 0 {
		idleSeconds = defaultSubmitHookTimeout
	}
	perCPU := 0.0
	if cpus > 0 && load > 0 {
		perCPU = load / float64(cpus)
	}
	return sysload.ScaleBudgetFor(time.Duration(idleSeconds)*time.Second, perCPU)
}

func markNoVerify(attributes map[string]string) (map[string]string, error) {
	if attributes == nil {
		attributes = make(map[string]string)
	}
	if _, exists := attributes["no_verify"]; !exists && len(attributes) >= db.MaxJobAttributes {
		return nil, fmt.Errorf("--no-verify cannot be recorded because the job already has %d attributes; remove an attribute and retry", db.MaxJobAttributes)
	}
	attributes["no_verify"] = "true"
	return attributes, nil
}

// effectiveSubmitHookTimeout returns a hook's time budget. A timeout the user
// configured is their explicit budget and stays fixed; only the code default
// stretches with load.
func effectiveSubmitHookTimeout(h config.SubmitHookConfig) time.Duration {
	if h.Timeout > 0 {
		return time.Duration(h.Timeout) * time.Second
	}
	return submitHookBudget(defaultSubmitHookTimeout, submitHookLoadAvg1(), submitHookCPUCount())
}

func mergeSubmitHooks(user, project []config.SubmitHookConfig) []config.SubmitHookConfig {
	out := make([]config.SubmitHookConfig, 0, len(user)+len(project))
	out = append(out, user...)
	out = append(out, project...)
	return out
}

func validateSubmitHooks(hooks []config.SubmitHookConfig) error {
	seen := make(map[string]bool, len(hooks))
	for _, h := range hooks {
		if strings.TrimSpace(h.ID) == "" {
			return errors.New("submit hook id is required")
		}
		if seen[h.ID] {
			return fmt.Errorf("duplicate submit hook id %q", h.ID)
		}
		seen[h.ID] = true
		if len(h.Command) == 0 || strings.TrimSpace(h.Command[0]) == "" {
			return fmt.Errorf("submit hook %q requires a command", h.ID)
		}
		if h.Mode != "" && h.Mode != "block" && h.Mode != "warn" {
			return fmt.Errorf("submit hook %q has invalid mode %q", h.ID, h.Mode)
		}
		if h.Timeout < 0 {
			return fmt.Errorf("submit hook %q timeout must not be negative", h.ID)
		}
	}
	return nil
}

func selectedHookScripts(patterns, scripts []string) ([]string, error) {
	if len(patterns) == 0 {
		return scripts, nil
	}
	var selected []string
	for _, script := range scripts {
		for _, pattern := range patterns {
			matched, err := matchSubmitGlob(pattern, filepath.ToSlash(script))
			if err != nil {
				return nil, err
			}
			if matched {
				selected = append(selected, script)
				break
			}
		}
	}
	return selected, nil
}

func matchSubmitGlob(pattern, name string) (bool, error) {
	patternParts := strings.Split(filepath.ToSlash(pattern), "/")
	nameParts := strings.Split(filepath.ToSlash(name), "/")
	for _, part := range patternParts {
		if part != "**" {
			if _, err := filepath.Match(part, ""); err != nil {
				return false, err
			}
		}
	}
	type position struct{ pattern, name int }
	seen := make(map[position]bool)
	matched := make(map[position]bool)
	var visit func(int, int) bool
	visit = func(patternIndex, nameIndex int) bool {
		key := position{pattern: patternIndex, name: nameIndex}
		if seen[key] {
			return matched[key]
		}
		seen[key] = true
		if patternIndex == len(patternParts) {
			matched[key] = nameIndex == len(nameParts)
			return matched[key]
		}
		if patternParts[patternIndex] == "**" {
			matched[key] = visit(patternIndex+1, nameIndex) ||
				nameIndex < len(nameParts) && visit(patternIndex, nameIndex+1)
			return matched[key]
		}
		if nameIndex >= len(nameParts) {
			return false
		}
		componentMatch, _ := filepath.Match(patternParts[patternIndex], nameParts[nameIndex])
		matched[key] = componentMatch && visit(patternIndex+1, nameIndex+1)
		return matched[key]
	}
	return visit(0, 0), nil
}

func expandSubmitHookCommand(command []string) ([]string, error) {
	out := append([]string(nil), command...)
	for i := range out {
		if out[i] == "~" || strings.HasPrefix(out[i], "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, err
			}
			out[i] = filepath.Join(home, strings.TrimPrefix(strings.TrimPrefix(out[i], "~"), string(filepath.Separator)))
		}
	}
	return out, nil
}

func submitHookEnvironment(base []string, dir, command string, scripts []string, project string) []string {
	values := []string{
		"WEFT_SUBMIT_DIR=" + dir,
		"WEFT_SUBMIT_COMMAND=" + command,
		"WEFT_SUBMIT_SCRIPTS=" + strings.Join(scripts, "\n"),
		"WEFT_SUBMIT_PROJECT=" + project,
	}
	for _, value := range values {
		key, _, _ := strings.Cut(value, "=")
		prefix := key + "="
		filtered := base[:0]
		for _, inherited := range base {
			if !strings.HasPrefix(inherited, prefix) {
				filtered = append(filtered, inherited)
			}
		}
		base = filtered
	}
	return append(base, values...)
}

type synchronizedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func runSubmitHooks(w io.Writer, hooks []config.SubmitHookConfig, dir, command, project string, scripts []string) error {
	if err := validateSubmitHooks(hooks); err != nil {
		return err
	}
	for _, hook := range hooks {
		selected, err := selectedHookScripts(hook.Match, scripts)
		if err != nil {
			return fmt.Errorf("submit hook %q match: %w", hook.ID, err)
		}
		if len(hook.Match) != 0 && len(selected) == 0 {
			fmt.Fprintf(w, "Pre-submit hook %s: skipped (no matching scripts; bypass: --no-verify)\n", hook.ID)
			continue
		}
		if hook.ID == "python-ty" {
			if reason := standalonePythonTySkipReason(command, selected, dir); reason != "" {
				fmt.Fprintf(w, "Pre-submit hook %s: skipped (%s)\n", hook.ID, reason)
				continue
			}
		}
		argv, err := expandSubmitHookCommand(hook.Command)
		if err != nil {
			return fmt.Errorf("submit hook %q: %w", hook.ID, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), effectiveSubmitHookTimeout(hook))
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir = dir
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Env = submitHookEnvironment(os.Environ(), dir, command, selected, project)
		var output synchronizedBuffer
		cmd.Stdout, cmd.Stderr = &output, &output
		fmt.Fprintf(w, "Pre-submit hook %s: running (bypass: --no-verify)\n", hook.ID)
		err = cmd.Start()
		timedOut := false
		if err == nil {
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case err = <-done:
			case <-ctx.Done():
				timedOut = true
				if cmd.Process != nil {
					_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				}
				err = <-done
			}
		}
		timedOut = timedOut || ctx.Err() != nil
		cancel()
		if timedOut {
			fmt.Fprintf(w, "warning: pre-submit hook %s timed out; result unknown; continuing\n", hook.ID)
			continue
		}
		if err == nil {
			fmt.Fprintf(w, "Pre-submit hook %s: passed\n", hook.ID)
			continue
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 3 {
			fmt.Fprintf(w, "warning: pre-submit hook %s unavailable (exit 3): %s\n", hook.ID, strings.TrimSpace(output.String()))
			continue
		}
		message := strings.TrimSpace(output.String())
		if message == "" {
			message = err.Error()
		}
		if effectiveSubmitHookMode(hook) == "block" {
			return fmt.Errorf("pre-submit hook %q failed: %s (bypass with --no-verify)", hook.ID, message)
		}
		fmt.Fprintf(w, "warning: pre-submit hook %s failed: %s (bypass with --no-verify)\n", hook.ID, message)
	}
	return nil
}

func stripSubmitWordQuotes(word string) string {
	if len(word) >= 2 && (word[0] == '\'' || word[0] == '"') && word[len(word)-1] == word[0] {
		return word[1 : len(word)-1]
	}
	return word
}

func simpleSubmitCommandWords(command string) []string {
	var words []string
	start := -1
	var quote byte
	escaped := false
	appendWord := func(end int) {
		if start < 0 {
			return
		}
		words = append(words, stripSubmitWordQuotes(command[start:end]))
		start = -1
	}
	for i := range len(command) {
		c := command[i]
		if start < 0 && !strings.ContainsRune(" \t\n\r\v\f", rune(c)) {
			start = i
		}
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && quote != '\'' {
			escaped = true
			continue
		}
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if strings.ContainsRune(" \t\n\r\v\f", rune(c)) {
			appendWord(i)
		}
	}
	appendWord(len(command))
	return words
}

func submitCommandWorkingDir(dir, command string) string {
	words := simpleSubmitCommandWords(command)
	if len(words) < 3 || words[0] != "cd" || words[2] != "&&" {
		return dir
	}
	target := words[1]
	if target == "" || target == "-" || strings.ContainsAny(target, "$*?~`") {
		return dir
	}
	if filepath.IsAbs(target) {
		return filepath.Clean(target)
	}
	return filepath.Join(dir, target)
}

func outputRedirection(word string) (redirect, consumesNext bool) {
	if strings.HasPrefix(word, "&") {
		rest := word[1:]
		switch rest {
		case ">", ">>", ">|", ">&":
			return true, true
		}
		if strings.HasPrefix(rest, ">") {
			return true, false
		}
	}
	i := 0
	for i < len(word) && word[i] >= '0' && word[i] <= '9' {
		i++
	}
	rest := word[i:]
	switch rest {
	case ">", ">>", ">|", ">&":
		return true, true
	}
	if strings.HasPrefix(rest, ">") {
		return true, false
	}
	return false, false
}

func snapshotPathFromCommand(dir, workingDir, candidate string) (string, bool) {
	if filepath.IsAbs(candidate) {
		return "", false
	}
	absolute := filepath.Join(workingDir, candidate)
	relative, err := filepath.Rel(dir, absolute)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
		return "", false
	}
	return filepath.Clean(relative), true
}

type submitHookPayloadContext struct {
	declarations   []runPayloadDeclaration
	inheritedNames []string
}

func submitHookScripts(dir, command string, payloads submitHookPayloadContext) ([]string, []string, error) {
	workingDir := submitCommandWorkingDir(dir, command)
	allScripts := dataloc.ExtractPythonScriptsInDir(workingDir, command)
	directCount := len(dataloc.ExtractPythonScripts(command))
	if directCount > len(allScripts) {
		directCount = len(allScripts)
	}
	scripts := append([]string(nil), allScripts[directCount:]...)
	for _, word := range simpleSubmitCommandWords(command) {
		if strings.HasSuffix(word, ".py") && !strings.Contains(word, "=") {
			scripts = append(scripts, word)
		}
	}
	declaredPayloads := make(map[string]string, len(payloads.declarations))
	for _, payload := range payloads.declarations {
		declaredPayloads[payload.Name] = payload.Path
	}
	inheritedNames := make(map[string]struct{}, len(payloads.inheritedNames))
	for _, name := range payloads.inheritedNames {
		inheritedNames[name] = struct{}{}
	}
	var skippedInherited []string
	for i, script := range scripts {
		var payloadName string
		switch {
		case strings.HasPrefix(script, "$WEFT_PAYLOAD_DIR/"):
			payloadName = strings.TrimPrefix(script, "$WEFT_PAYLOAD_DIR/")
		case strings.HasPrefix(script, "${WEFT_PAYLOAD_DIR}/"):
			payloadName = strings.TrimPrefix(script, "${WEFT_PAYLOAD_DIR}/")
		}
		if payloadName != "" {
			source, ok := declaredPayloads[payloadName]
			if !ok {
				if _, inherited := inheritedNames[payloadName]; inherited {
					scripts[i] = ""
					skippedInherited = append(skippedInherited, payloadName)
					continue
				}
				return nil, nil, fmt.Errorf("Python entrypoint references WEFT_PAYLOAD_DIR/%s but no matching --payload %s=... was declared", payloadName, payloadName)
			}
			if !filepath.IsAbs(source) {
				source = filepath.Join(dir, source)
			}
			scripts[i] = source
			continue
		}
		if !filepath.IsAbs(script) {
			scripts[i] = filepath.Join(workingDir, script)
		}
	}
	filtered := scripts[:0]
	for _, script := range scripts {
		if script != "" {
			filtered = append(filtered, script)
		}
	}
	return relativeSubmitScripts(dir, filtered), uniqueSorted(skippedInherited), nil
}

func standalonePythonTySkipReason(command string, scripts []string, dir string) string {
	words := simpleSubmitCommandWords(command)
	for i, word := range words {
		if filepath.Base(word) != "uv" {
			continue
		}
		var hasRun, noProject bool
		for _, arg := range words[i+1:] {
			if arg == "&&" || arg == "||" || arg == ";" {
				break
			}
			hasRun = hasRun || arg == "run"
			noProject = noProject || arg == "--no-project"
		}
		if hasRun && noProject {
			return "standalone uv command environment is not supported by the project-venv ty hook; ruff still checks the resolved source"
		}
	}
	for _, script := range scripts {
		path := script
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		if dataloc.ScriptHasPEP723Metadata(dir, "", path) {
			return "PEP 723 standalone script environment is not supported by the project-venv ty hook; ruff still checks the resolved source"
		}
	}
	return ""
}

func runSnapshotPreflight(w io.Writer, dir, command string, inputs, needs []string) error {
	declared := make(map[string]bool)
	var declaredDirs []string
	overlays, err := srcsync.LocalInputOverlays(dir, inputs, srcsync.SkipMissingLocalInput)
	if err != nil {
		fmt.Fprintf(w, "warning: snapshot preflight could not resolve declared local inputs: %v\n", err)
	} else {
		for _, overlay := range overlays {
			path := filepath.Clean(overlay.Rel)
			declared[path] = true
			if overlay.IsDir {
				declaredDirs = append(declaredDirs, path)
			}
		}
	}
	for _, need := range needs {
		if strings.HasPrefix(need, "asset:") {
			continue
		}
		path, _, _ := strings.Cut(need, ":")
		isDirectory := strings.HasSuffix(strings.TrimSpace(path), string(filepath.Separator))
		path = filepath.Clean(path)
		declared[path] = true
		if isDirectory {
			declaredDirs = append(declaredDirs, path)
		} else if info, err := os.Stat(filepath.Join(dir, path)); err == nil && info.IsDir() {
			declaredDirs = append(declaredDirs, path)
		}
	}
	words := simpleSubmitCommandWords(command)
	workingDir := submitCommandWorkingDir(dir, command)
	var excluded []string
	for i := 0; i < len(words); {
		if redirect, consumesNext := outputRedirection(words[i]); redirect {
			i++
			if consumesNext && i < len(words) {
				i++
			}
			continue
		}
		token := words[i]
		i++
		candidate := strings.Trim(token, "`()[]{};,:")
		if _, value, ok := strings.Cut(candidate, "="); ok {
			candidate = stripSubmitWordQuotes(strings.Trim(value, "`()[]{};,:"))
		} else {
			candidate = stripSubmitWordQuotes(candidate)
		}
		if candidate == "" || filepath.IsAbs(candidate) || strings.HasPrefix(candidate, "-") || strings.HasPrefix(candidate, "~") || strings.Contains(candidate, ":") {
			continue
		}
		path, insideSnapshot := snapshotPathFromCommand(dir, workingDir, candidate)
		if !insideSnapshot || path == "." || snapshotPathDeclared(path, declared, declaredDirs) {
			continue
		}
		_, err := os.Stat(filepath.Join(dir, path))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			fmt.Fprintf(w, "warning: snapshot preflight could not determine whether %s is included: %v\n", path, err)
			continue
		}
		isExcluded, err := srcsync.SourcePathExcluded(dir, path)
		if err != nil {
			fmt.Fprintf(w, "warning: snapshot preflight could not determine whether %s is included: %v\n", path, err)
			continue
		}
		if isExcluded {
			excluded = append(excluded, path)
		}
	}
	if len(excluded) != 0 {
		return fmt.Errorf("snapshot preflight refused command paths excluded from the source snapshot: %s; declare them with --input local:<path>, --needs <path>:<version>, or [tool.weft] inputs, or bypass with --no-verify", strings.Join(uniqueSorted(excluded), ", "))
	}
	return nil
}

func snapshotPathDeclared(path string, declared map[string]bool, directories []string) bool {
	if declared[path] {
		return true
	}
	for _, directory := range directories {
		relative, err := filepath.Rel(directory, path)
		if err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) && !filepath.IsAbs(relative) {
			return true
		}
	}
	return false
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := values[:0]
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return out
}

func relativeSubmitScripts(dir string, scripts []string) []string {
	relative := make([]string, 0, len(scripts))
	for _, script := range scripts {
		if filepath.IsAbs(script) {
			if rel, err := filepath.Rel(dir, script); err == nil {
				script = rel
			}
		}
		relative = append(relative, filepath.ToSlash(filepath.Clean(script)))
	}
	return relative
}

func runPreSubmitChecks(w io.Writer, hooks []config.SubmitHookConfig, dir, command, project string, inputs, needs []string, payloads ...submitHookPayloadContext) error {
	var payloadContext submitHookPayloadContext
	if len(payloads) != 0 {
		payloadContext = payloads[0]
	}
	scripts, skippedInherited, err := submitHookScripts(dir, command, payloadContext)
	if err != nil {
		return err
	}
	if len(skippedInherited) != 0 {
		fmt.Fprintf(w, "Pre-submit checks: skipped inherited payload entrypoint(s) %s because no local source path is declared for the inherited bytes; the default Python hooks do not check these files\n", strings.Join(skippedInherited, ", "))
	}
	if err := runSubmitHooks(w, hooks, dir, command, project, scripts); err != nil {
		return err
	}
	return runSnapshotPreflight(w, dir, command, inputs, needs)
}

func runPreSubmitChecksOrSkip(w io.Writer, hooks []config.SubmitHookConfig, dir, command, project string, inputs, needs []string, skip bool, attributes map[string]string, payloads ...submitHookPayloadContext) (map[string]string, error) {
	if skip {
		fmt.Fprintln(w, "Pre-submit checks skipped (--no-verify).")
		return markNoVerify(attributes)
	}
	delete(attributes, "no_verify")
	return attributes, runPreSubmitChecks(w, hooks, dir, command, project, inputs, needs, payloads...)
}

func effectiveSubmitHookMode(h config.SubmitHookConfig) string {
	if h.Mode == "" {
		return "block"
	}
	return h.Mode
}

func listSubmitHooks(cmd *cobra.Command, _ []string) error {
	user, err := config.Load()
	if err != nil {
		return err
	}
	project, path, err := config.LoadProjectConfigWithPath(".")
	if err != nil {
		return err
	}
	var projectHooks []config.SubmitHookConfig
	if project != nil {
		projectHooks = project.Submit.Hooks
	}
	for _, pair := range []struct {
		source string
		hooks  []config.SubmitHookConfig
	}{{"user", user.Submit.Hooks}, {"project", projectHooks}} {
		for _, hook := range pair.hooks {
			fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\t%s\t%s\n", pair.source, hook.ID, effectiveSubmitHookMode(hook), strings.Join(hook.Command, " "))
		}
	}
	if path != "" {
		fmt.Fprintf(cmd.OutOrStdout(), "Project config: %s\n", path)
	}
	return nil
}

const pythonCheckScript = `#!/bin/sh
set -u
mode=${1:-}
case "$mode" in
  ruff)
    command -v ruff >/dev/null 2>&1 || exit 3
    cd "$WEFT_SUBMIT_DIR" || exit 1
    set -f
    set --
    old_ifs=$IFS; IFS='
'
    for script in $WEFT_SUBMIT_SCRIPTS; do [ -n "$script" ] && set -- "$@" "$script"; done
    IFS=$old_ifs
    [ "$#" -gt 0 ] || exit 0
    ruff check --select F --no-fix --output-format concise "$@"
    status=$?
    [ "$status" -eq 0 ] && exit 0
    exit 1
    ;;
  ty)
    cd "$WEFT_SUBMIT_DIR" || exit 1
    if [ -f pyproject.toml ] && [ -f uv.lock ] && awk '
      /^\[dependency-groups\][[:space:]]*$/ { groups=1; uv=0; dev=0; next }
      /^\[project\.optional-dependencies\][[:space:]]*$/ { groups=1; uv=0; dev=0; next }
      /^\[tool\.uv\][[:space:]]*$/ { uv=1; groups=0; dev=0; next }
      /^\[/ { if ($0 !~ /^\[dependency-groups\][[:space:]]*$/ && $0 !~ /^\[project\.optional-dependencies\][[:space:]]*$/ && $0 !~ /^\[tool\.uv\][[:space:]]*$/) { groups=0; uv=0; dev=0 } }
      groups && /^[[:space:]]*[[:alnum:]_-]+[[:space:]]*=/ { dev = ($0 ~ /^[[:space:]]*dev[[:space:]]*=/) }
      uv && /^[[:space:]]*[[:alnum:]_-]+[[:space:]]*=/ { dev = ($0 ~ /^[[:space:]]*dev-dependencies[[:space:]]*=/) }
      dev && /(^|[^[:alnum:]_-])ty([<=>[:space:]",]|$)/ { found=1 }
      END { exit !found }
    ' pyproject.toml; then
      command -v uv >/dev/null 2>&1 || exit 3
      runner='uv run --frozen ty check'
    else
      command -v ty >/dev/null 2>&1 || exit 3
      runner='ty check'
    fi
    set -f
    set --
    old_ifs=$IFS; IFS='
'
    for script in $WEFT_SUBMIT_SCRIPTS; do [ -n "$script" ] && set -- "$@" "$script"; done
    IFS=$old_ifs
    [ "$#" -gt 0 ] || exit 0
    # Keep argv boundaries while supporting either runner.
    if [ "$runner" = 'uv run --frozen ty check' ]; then uv run --frozen ty check "$@"; else ty check "$@"; fi
    status=$?
    [ "$status" -eq 0 ] && exit 0
    exit 1
    ;;
  *) exit 3 ;;
esac
`

func submitHookTableFields(raw interface{}) (string, []string, bool) {
	var id, command interface{}
	switch table := raw.(type) {
	case map[string]interface{}:
		id, command = table["id"], table["command"]
	case *toml.Tree:
		id, command = table.Get("id"), table.Get("command")
	default:
		return "", nil, false
	}
	hookID, ok := id.(string)
	if !ok {
		return "", nil, false
	}
	switch values := command.(type) {
	case []string:
		return hookID, values, true
	case []interface{}:
		out := make([]string, len(values))
		for i, value := range values {
			text, ok := value.(string)
			if !ok {
				return hookID, nil, false
			}
			out[i] = text
		}
		return hookID, out, true
	default:
		return hookID, nil, false
	}
}

func installPythonHooks(cmd *cobra.Command, _ []string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	hookPath := filepath.Join(home, ".config", "weft", "hooks", "python-check")
	if err := os.MkdirAll(filepath.Dir(hookPath), 0o755); err != nil {
		return err
	}
	contents, err := os.ReadFile(hookPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	changed := string(contents) != pythonCheckScript
	if changed {
		if err := os.WriteFile(hookPath, []byte(pythonCheckScript), 0o755); err != nil {
			return err
		}
	}
	if err := os.Chmod(hookPath, 0o755); err != nil {
		return err
	}
	if changed {
		fmt.Fprintf(cmd.OutOrStdout(), "Installed %s\n", hookPath)
	} else {
		fmt.Fprintf(cmd.OutOrStdout(), "Unchanged %s\n", hookPath)
	}
	var added []string
	err = config.UpdateGlobalTOML(func(tree *toml.Tree) error {
		var hooks []interface{}
		if value := tree.GetPath([]string{"submit", "hooks"}); value != nil {
			switch items := value.(type) {
			case []interface{}:
				hooks = append(hooks, items...)
			case []*toml.Tree:
				for _, item := range items {
					hooks = append(hooks, item)
				}
			default:
				return errors.New("submit.hooks must be an array of tables")
			}
		}
		for _, h := range []config.SubmitHookConfig{
			{ID: "python-ruff", Command: []string{"~/.config/weft/hooks/python-check", "ruff"}, Match: []string{"*.py", "**/*.py"}, Mode: "block"},
			{ID: "python-ty", Command: []string{"~/.config/weft/hooks/python-check", "ty"}, Match: []string{"*.py", "**/*.py"}, Mode: "warn"},
		} {
			found := false
			for _, raw := range hooks {
				id, command, ok := submitHookTableFields(raw)
				if !ok || id != h.ID {
					continue
				}
				found = true
				if !reflect.DeepEqual(command, h.Command) {
					return fmt.Errorf("submit hook %q already exists with a different command", h.ID)
				}
				break
			}
			if !found {
				table, err := toml.TreeFromMap(map[string]interface{}{"id": h.ID, "command": h.Command, "match": h.Match, "mode": h.Mode})
				if err != nil {
					return fmt.Errorf("build submit hook %q: %w", h.ID, err)
				}
				hooks = append(hooks, table)
				added = append(added, h.ID)
			}
		}
		tree.SetPath([]string{"submit", "hooks"}, hooks)
		return nil
	})
	if err != nil {
		return err
	}
	if len(added) > 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "Configured hooks: %s\n", strings.Join(added, ", "))
	}
	return nil
}
