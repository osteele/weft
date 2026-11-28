package dataloc

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/osteele/weft/internal/commandintent"
	"mvdan.cc/sh/v3/syntax"
)

// DirectUVRunPEP723Script returns the script path from a simple direct
// `uv run ... script.py` command, invoked directly or through the pinned
// `uv tool run --from uv==X.Y.Z uv run ...` launcher, when that script
// contains PEP 723 metadata. An empty result means the command's environment
// ownership is not proven.
func DirectUVRunPEP723Script(dir, command string) string {
	script := directUVRunScript(command)
	if script == "" || !ScriptHasPEP723Metadata(dir, command, script) {
		return ""
	}
	return script
}

// neutralCommands are shell builtins and utilities that never import the
// project's Python packages, so a step running one says nothing about which
// environment the job's torch comes from.
var neutralCommands = map[string]bool{
	"cd": true, "pushd": true, "popd": true, "pwd": true, "export": true,
	"unset": true, "set": true, "true": true,
	"false": true, "test": true, "[": true, "echo": true, "printf": true,
	"mkdir": true, "rm": true, "cp": true, "mv": true, "ln": true,
	"touch": true, "ls": true, "cat": true, "tee": true, "sleep": true,
	"date": true, "nvidia-smi": true,
}

// commandWrappers run the rest of the step as the command.
var commandWrappers = map[string]bool{"env": true, "time": true, "nohup": true, "exec": true}

// scanShellPythonSteps parses command as bash and classifies every simple
// command, including those in command substitutions, subshells, pipelines,
// lists and compound statements; heredoc bodies are data. It returns the PEP
// 723 scripts run in their own environments by direct `uv run [opts] X.py`
// steps, whether some step may run Python in the project environment:
// `uv run python ...`, `uv run` of a tool or of a script without PEP 723
// metadata, bare `python ...`, or any executable that is not a known
// non-Python command — and whether project-environment resolution remains
// possible despite a job-owned runtime declaration. `uv run` imports its
// project environment; qualified interpreters, environment redirection,
// shell wrappers, and unresolved executable scope remain conservative.
// Bare Python uses the ambient runtime when the job owns its environment.
// Without that declaration, callers retain the projectPython fallback.
func scanShellPythonSteps(dir, command string) (scripts []string, projectPython, projectEnvImport bool) {
	command = commandintent.Submitted(command)
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil {
		return nil, true, true
	}
	syntax.Walk(file, func(node syntax.Node) bool {
		if assignment, ok := node.(*syntax.Assign); ok && assignment.Name != nil && pythonEnvironmentVariable(assignment.Name.Value) {
			projectEnvImport = true
		}
		call, ok := node.(*syntax.CallExpr)
		if !ok {
			return true
		}
		script, project, imports := classifyShellCall(dir, command, call)
		if script != "" {
			scripts = append(scripts, script)
		}
		projectPython = projectPython || project
		projectEnvImport = projectEnvImport || imports
		return true
	})
	return scripts, projectPython, projectEnvImport
}

// CommandImportsProjectEnv reports whether project-environment resolution
// remains possible despite a job-owned runtime declaration. Bare Python uses
// the ambient runtime; uv project commands, qualified interpreters, explicit
// environment redirection, and unresolved scope retain project bounds.
func CommandImportsProjectEnv(dir, command string) bool {
	_, _, imports := scanShellPythonSteps(dir, command)
	return imports
}

// ProjectEnvImportable includes external job and script environment declarations.
// Only variable names are inspected; values may contain secrets.
func ProjectEnvImportable(dir, command, setupPolicy string, envVars []string, meta *ScriptMeta) bool {
	if setupPolicy != "none" || declaresPythonEnvironment(envVars, meta) {
		return true
	}
	return CommandImportsProjectEnv(dir, command)
}

func declaresPythonEnvironment(envVars []string, meta *ScriptMeta) bool {
	for _, entry := range envVars {
		name, _, _ := strings.Cut(entry, "=")
		if pythonEnvironmentVariable(name) {
			return true
		}
	}
	if meta != nil {
		for name := range meta.Env {
			if pythonEnvironmentVariable(name) {
				return true
			}
		}
	}
	return false
}

// classifyShellCall returns the PEP 723 script a simple command runs in its
// own environment, whether it may run project-environment Python, and whether
// project-environment imports remain possible under job-owned setup.
func classifyShellCall(dir, command string, call *syntax.CallExpr) (script string, projectPython, projectEnvImport bool) {
	words := make([]string, 0, len(call.Args))
	for _, arg := range call.Args {
		word, ok := literalWord(arg)
		if !ok {
			if len(words) == 0 {
				return "", true, true // The executable scope is unknown.
			}
			word = dynamicWord
		}
		words = append(words, word)
	}
	i := 0
	importsEnvironment := false
	for i < len(words) {
		if isShellAssignment(words[i]) {
			name, _, _ := strings.Cut(words[i], "=")
			importsEnvironment = importsEnvironment || pythonEnvironmentVariable(name)
			i++
			continue
		}
		if !commandWrappers[filepath.Base(words[i])] {
			break
		}
		i++
		if i < len(words) && words[i] == "--" {
			i++
		}
		if i < len(words) && strings.HasPrefix(words[i], "-") {
			return "", true, true // Wrapper options leave executable scope unknown.
		}
	}
	if i >= len(words) {
		return "", false, false // Assignments only.
	}
	if words[i] == dynamicWord {
		return "", true, true
	}
	switch name := filepath.Base(words[i]); {
	case name == "uv":
		kind, runArgs := classifyUVInvocation(words[i+1:])
		switch kind {
		case uvNoProjectPython:
			return "", false, false
		case uvUnresolvedLauncher:
			return "", true, true
		}
		target := uvRunTarget(runArgs)
		if strings.HasSuffix(target, ".py") && ScriptHasPEP723Metadata(dir, command, target) {
			return target, false, importsEnvironment
		}
		return "", true, true
	case name == "uvx":
		// Tool launch alone does not prove direct script environment ownership.
		kind, _ := classifyUVToolInvocation(words[i+1:])
		importsProject := kind != uvNoProjectPython
		return "", importsProject, importsProject
	case neutralCommands[name]:
		return "", false, false
	case isPythonLauncherName(name):
		return "", true, words[i] != name || importsEnvironment
	case name == "bash" || name == "sh" || name == "zsh" || name == "source" || name == ".":
		return "", true, true
	default:
		return "", true, false
	}
}

var pythonEnvironmentVariables = [...]string{
	"PATH", "PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT",
}

func pythonEnvironmentVariable(name string) bool {
	for _, candidate := range pythonEnvironmentVariables {
		if name == candidate {
			return true
		}
	}
	return false
}

// isPythonLauncherName reports whether the executable name invokes a Python
// interpreter. The invocation is itself proof that Python runs, wherever its
// environment resolves from — a project venv on PATH, an activated
// environment, or the system. Path-qualified spellings have already been
// reduced by filepath.Base, so .venv/bin/python and /usr/bin/python3.12
// classify here too.
func isPythonLauncherName(name string) bool {
	if name == "python" || name == "python3" {
		return true
	}
	rest, ok := strings.CutPrefix(name, "python3.")
	if !ok || rest == "" {
		return false
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// literalWord returns w's value with quoting removed when w is a static
// string, and ok=false when it contains an expansion or substitution.
func literalWord(w *syntax.Word) (string, bool) {
	var b strings.Builder
	for _, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			b.WriteString(unescapeShell(p.Value, ""))
		case *syntax.SglQuoted:
			if p.Dollar {
				return "", false // $'...' applies ANSI-C escapes.
			}
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, qp := range p.Parts {
				lit, ok := qp.(*syntax.Lit)
				if !ok {
					return "", false
				}
				b.WriteString(unescapeShell(lit.Value, "$`\"\\\n"))
			}
		default:
			return "", false
		}
	}
	return b.String(), true
}

// unescapeShell removes backslash escapes from literal shell text. Outside
// double quotes (escapable == "") a backslash escapes any character; inside
// them it escapes only the characters in escapable. An escaped newline is a
// line continuation and is dropped.
func unescapeShell(s, escapable string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && (escapable == "" || strings.IndexByte(escapable, s[i+1]) >= 0) {
			i++
			if s[i] == '\n' {
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func directUVRunScript(command string) string {
	command = commandintent.Submitted(command)
	// Compound commands may contain another step that needs the project
	// environment. Decline inference rather than skipping its setup.
	for _, operator := range []string{"&&", "||", "|", ";", "\n"} {
		if strings.Contains(command, operator) {
			return ""
		}
	}
	tokens := strings.Fields(command)
	for i, token := range tokens {
		tokens[i] = trimShellToken(token)
	}
	i := 0
	for i < len(tokens) && isShellAssignment(tokens[i]) {
		i++
	}
	if i >= len(tokens) || filepath.Base(tokens[i]) != "uv" {
		return ""
	}
	kind, runArgs := classifyUVInvocation(tokens[i+1:])
	if kind != uvRunCommand {
		return ""
	}
	script := uvRunTarget(runArgs)
	if !strings.HasSuffix(script, ".py") {
		return ""
	}
	return script
}

// UVRunScriptInvocation preserves the shell prefix that selects a direct
// script's uv environment. Prefix ends immediately before the script token.
type UVRunScriptInvocation struct {
	Script string
	Prefix string
}

// ParseUVRunScriptInvocation recognizes one literal uv script invocation,
// including the pinned uv tool launcher. Script arguments are not probe args.
func ParseUVRunScriptInvocation(command string) *UVRunScriptInvocation {
	command = commandintent.Submitted(command)
	call, words, executable, err := parseShellInvocation(command)
	if err != nil || call == nil || filepath.Base(words[executable]) != "uv" {
		return nil
	}
	kind, runArgs := classifyUVInvocation(words[executable+1:])
	target := uvRunTargetIndex(runArgs)
	if kind != uvRunCommand || target >= len(runArgs) {
		return nil
	}
	for _, option := range runArgs[:target] {
		if option == "-m" || option == "--module" {
			return nil
		}
	}
	target += len(words) - len(runArgs)
	for _, word := range words[executable : target+1] {
		if word == dynamicWord {
			return nil
		}
	}
	if !strings.HasSuffix(words[target], ".py") {
		return nil
	}
	if !safeInvocationPrefix(call, target) {
		return nil
	}
	return &UVRunScriptInvocation{
		Script: words[target],
		Prefix: invocationWords(command, call, target-1) + " ",
	}
}

// UVRunMayPrepareEnvironment identifies probes that can synchronize a uv
// environment. Inherited UV_NO_SYNC is not proof of preparation: the submitted
// shell prefix can unset it. An explicit --no-sync keeps the probe-only budget.
func UVRunMayPrepareEnvironment(command string) bool {
	_, words, executable, err := parseShellInvocation(commandintent.Submitted(command))
	if err != nil || executable >= len(words) || filepath.Base(words[executable]) != "uv" {
		return false
	}
	kind, args := classifyUVInvocation(words[executable+1:])
	if kind != uvRunCommand {
		return false
	}
	target := uvRunTargetIndex(args)
	if target >= len(args) {
		return false
	}
	for index := 0; index < target; index++ {
		if args[index] == "--no-sync" {
			return false
		}
		if uvRunOptionTakesValue(args[index]) && !strings.Contains(args[index], "=") {
			index++
		}
	}
	return true
}

// UVCommandMayClearNoSync reports whether the command can defeat a
// runner-injected UV_NO_SYNC=1, or whether its effects cannot be proven from
// the submitted shell syntax. The shortcut is optional; opaque commands are
// conservatively declined.
func UVCommandMayClearNoSync(command string) bool {
	file, err := syntax.NewParser().Parse(strings.NewReader(commandintent.Submitted(command)), "")
	if err != nil || file == nil || len(file.Stmts) != 1 || strings.Contains(command, "UV_NO_SYNC") {
		return true
	}
	return !safeNoSyncCommandStmt(file.Stmts[0])
}

// TorchShortcutEvidence contains positive runtime observations required before
// the image-provided Torch stack may replace locked packages. False is the
// conservative default for evidence a caller cannot establish.
type TorchShortcutEvidence struct {
	PythonCompatible            bool
	InterpreterSelectionMatches bool
	LockCurrentAndCanonical     bool
	ImagePackagesMatchLock      bool
	EffectiveEnvironmentMatches bool
}

// SystemTorchShortcutEligible is the shared final gate for runtime use and
// disk estimates. The runtime sets each evidence bit only after its probes
// succeed; estimators without the image's installed distributions keep the
// zero value and reserve full CUDA setup headroom.
func SystemTorchShortcutEligible(command string, evidence TorchShortcutEvidence) bool {
	return !UVCommandMayClearNoSync(command) &&
		evidence.PythonCompatible &&
		evidence.InterpreterSelectionMatches &&
		evidence.LockCurrentAndCanonical &&
		evidence.ImagePackagesMatchLock &&
		evidence.EffectiveEnvironmentMatches
}

// safeNoSyncCommandStmt recognizes only a single simple Python/uv invocation,
// or an && chain of those invocations. Everything else is opaque to this
// optimization and must use the ordinary full sync.
func safeNoSyncCommandStmt(stmt *syntax.Stmt) bool {
	if stmt == nil || stmt.Background || stmt.Coprocess || stmt.Negated || len(stmt.Redirs) != 0 {
		return false
	}
	switch command := stmt.Cmd.(type) {
	case *syntax.CallExpr:
		return safeNoSyncCall(command)
	case *syntax.BinaryCmd:
		return command.Op == syntax.AndStmt && safeNoSyncCommandStmt(command.X) && safeNoSyncCommandStmt(command.Y)
	default:
		return false
	}
}

func safeNoSyncCall(call *syntax.CallExpr) bool {
	if call == nil || len(call.Assigns) != 0 || len(call.Args) == 0 {
		return false
	}
	words := make([]string, len(call.Args))
	for i, arg := range call.Args {
		word, literal := literalWord(arg)
		if !literal || strings.ContainsAny(word, "*?[]{") {
			return false
		}
		words[i] = word
	}
	switch filepath.Base(words[0]) {
	case "uv":
		for _, word := range words[1:] {
			if word == "sync" {
				return false
			}
		}
		return safeUVRunPython(words[1:])
	default:
		return isPythonLauncherName(filepath.Base(words[0])) && safePythonScriptInvocation(words)
	}
}

func safeUVRunPython(args []string) bool {
	if len(args) == 0 || args[0] != "run" {
		return false
	}
	args = args[1:]
	target := 0
	for target < len(args) {
		word := args[target]
		if word == "--" {
			target++
			break
		}
		if !strings.HasPrefix(word, "-") {
			break
		}
		if uvRunOptionTakesValue(word) {
			if strings.Contains(word, "=") {
				target++
			} else if target+1 < len(args) {
				target += 2
			} else {
				return false
			}
			continue
		}
		switch word {
		case "--locked", "--frozen", "--offline", "--exact", "--no-sync", "--no-project", "--isolated", "--no-config", "--quiet", "-q", "--verbose", "-v":
			target++
		default:
			return false
		}
	}
	if target >= len(args) || !isPythonLauncherName(filepath.Base(args[target])) {
		return false
	}
	return safePythonScriptInvocation(args[target:])
}

func safePythonScriptInvocation(args []string) bool {
	if len(args) == 0 || !isPythonLauncherName(filepath.Base(args[0])) {
		return false
	}
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return i+1 < len(args) && args[i+1] != "-"
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			return arg != "-"
		}
		if strings.HasPrefix(arg, "--") {
			return false
		}
		flags := arg[1:]
		if strings.ContainsAny(flags, "cm") {
			return false
		}
		if flags == "W" || flags == "X" {
			if i+1 >= len(args) {
				return false
			}
			i++
			continue
		}
		if flags == "" || strings.IndexFunc(flags, func(r rune) bool { return !strings.ContainsRune("BEIOqsSuv", r) }) >= 0 {
			return false
		}
	}
	return false
}

// PythonInterpreterCommandPrefix preserves a submitted interpreter and its
// shell environment, excluding the workload and its arguments. It never runs
// command substitutions or process substitutions to discover that environment.
func PythonInterpreterCommandPrefix(command string) (string, error) {
	command = commandintent.Submitted(command)
	call, words, executable, err := parseShellInvocation(command)
	if err != nil && (call == nil || executable < len(words) && (filepath.Base(words[executable]) == "uv" || isPythonLauncherName(filepath.Base(words[executable])))) {
		return "", err
	}
	if call == nil {
		return "", nil
	}
	return pythonInterpreterInvocationPrefix(command, call, words, executable)
}

func pythonInterpreterInvocationPrefix(command string, call *syntax.CallExpr, words []string, executable int) (string, error) {
	if words[executable] == dynamicWord {
		return "", errors.New("cannot determine the submitted Python interpreter")
	}
	target := executable
	if filepath.Base(words[executable]) == "uv" {
		kind, runArgs := classifyUVInvocation(words[executable+1:])
		if kind == uvUnresolvedLauncher {
			return "", errors.New("cannot determine uv launcher scope for CUDA preflight")
		}
		if kind != uvRunCommand {
			return "", nil
		}
		index := uvRunTargetIndex(runArgs)
		if index >= len(runArgs) {
			return "", errors.New("cannot determine uv run workload and interpreter scope")
		}
		target = len(words) - len(runArgs) + index
		for _, word := range words[executable : target+1] {
			if word == dynamicWord {
				return "", errors.New("cannot safely reproduce unresolved uv interpreter options")
			}
		}
		if !safeInvocationPrefix(call, target) {
			return "", errors.New("cannot safely reproduce Python interpreter environment for CUDA preflight")
		}
		workloadSelector := false
		for _, option := range runArgs[:index] {
			if option == "-m" || option == "--module" || option == "--script" {
				workloadSelector = true
				break
			}
		}
		if workloadSelector || !isPythonLauncherName(filepath.Base(words[target])) {
			// Keep environment options, not selectors for the user workload.
			var args []string
			for j := executable; j < target; j++ {
				w := words[j]
				if w == "-m" || w == "--module" || w == "--script" || w == "--" {
					continue
				}
				args = append(args, shellWord(w))
			}
			prefix := invocationWords(command, call, executable-1)
			if prefix != "" {
				prefix += " "
			}
			return prefix + strings.Join(args, " ") + " python", nil
		}
	}
	if !isPythonLauncherName(filepath.Base(words[target])) {
		return "", nil
	}
	end := target + 1
	for end < len(words) {
		word := words[end]
		if word == dynamicWord {
			return "", errors.New("cannot safely distinguish Python interpreter options from the workload")
		}
		if word == "-" || word == "--" || !strings.HasPrefix(word, "-") {
			break
		}
		if strings.HasPrefix(word, "--help") || word == "--version" {
			return "", errors.New("Python informational options cannot run a CUDA preflight")
		}
		if !strings.HasPrefix(word, "--") && !strings.HasPrefix(word, "-W") && !strings.HasPrefix(word, "-X") {
			mode := strings.IndexAny(word[1:], "cm")
			flags := word[1:]
			if mode >= 0 {
				flags = flags[:mode]
			}
			if strings.ContainsAny(flags, "hVix") {
				return "", errors.New("Python interactive or informational options cannot run a CUDA preflight")
			}
			if mode >= 0 {
				if mode == 0 {
					break
				}
				if !safeInvocationPrefix(call, end) {
					return "", errors.New("cannot safely reproduce Python interpreter environment for CUDA preflight")
				}
				return invocationWords(command, call, end-1) + " " + shellWord(word[:mode+1]), nil
			}
		}
		end++
		if word == "-W" || word == "-X" || word == "--check-hash-based-pycs" {
			if end >= len(words) {
				return "", errors.New("incomplete Python interpreter option for CUDA preflight")
			}
			end++
		}
	}
	if !safeInvocationPrefix(call, end) {
		return "", errors.New("cannot safely reproduce Python interpreter environment for CUDA preflight")
	}
	return invocationWords(command, call, end-1), nil
}

// sharedLockedProjectPrefix excludes script-owned and isolated environments.
// Only an explicit Python workload under the same locked project can share a probe.
func sharedLockedProjectPrefix(command string, call *syntax.CallExpr, words []string, executable int) string {
	if executable >= len(words) || filepath.Base(words[executable]) != "uv" {
		return ""
	}
	kind, args := classifyUVInvocation(words[executable+1:])
	target := uvRunTargetIndex(args)
	if kind != uvRunCommand || target >= len(args) || !isPythonLauncherName(filepath.Base(args[target])) {
		return ""
	}
	locked := false
	for i := 0; i < target; i++ {
		switch args[i] {
		case "--locked":
			locked = true
		case "--isolated", "--no-project", "--script", "-m", "--module":
			return ""
		}
		if uvRunOptionTakesValue(args[i]) && !strings.Contains(args[i], "=") {
			i++
		}
	}
	if !locked {
		return ""
	}
	prefix, err := pythonInterpreterInvocationPrefix(command, call, words, executable)
	if err != nil {
		return ""
	}
	// Stages share a probe only when their prefixes are textually identical,
	// which proves nothing once a prefix contains an expansion: `X="$?"` can
	// evaluate differently in each stage. The prefix is a verbatim copy of the
	// command, so any `$` or backquote marks a value that is not provably
	// stable; refuse to share rather than evaluate it.
	if strings.ContainsAny(prefix, "$`") {
		return ""
	}
	return prefix
}

func parseShellInvocation(command string) (*syntax.CallExpr, []string, int, error) {
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil {
		return nil, nil, 0, nil
	}
	var calls []*syntax.CallExpr
	unsafeScope := false
	hasRedirection := false
	unprovenSharedPreparation := false
	var visit func(*syntax.Stmt)
	visit = func(stmt *syntax.Stmt) {
		hasRedirection = hasRedirection || len(stmt.Redirs) > 0
		if stmt.Background || stmt.Coprocess || stmt.Negated {
			unsafeScope = true
		}
		switch cmd := stmt.Cmd.(type) {
		case *syntax.CallExpr:
			calls = append(calls, cmd)
		case *syntax.BinaryCmd:
			if cmd.Op != syntax.AndStmt && cmd.Op != syntax.OrStmt {
				unsafeScope = true
			}
			visit(cmd.X)
			visit(cmd.Y)
		default:
			unsafeScope = true
			syntax.Walk(stmt, func(node syntax.Node) bool {
				if call, ok := node.(*syntax.CallExpr); ok {
					calls = append(calls, call)
				}
				return true
			})
		}
	}
	for _, stmt := range file.Stmts {
		visit(stmt)
	}
	var selected *syntax.CallExpr
	var selectedWords []string
	selectedExecutable := 0
	precedingScopeChange := false
	for _, call := range calls {
		candidate, words, executable, callErr := parseSimpleShellInvocation(call)
		if candidate == nil {
			if callErr != nil {
				return nil, nil, 0, callErr
			}
			if len(call.Assigns) > 0 {
				precedingScopeChange = true
			}
			continue
		}
		name := filepath.Base(words[executable])
		isTarget := isPythonLauncherName(name) || words[executable] == dynamicWord
		if name == "uv" {
			kind, _ := classifyUVInvocation(words[executable+1:])
			isTarget = kind == uvRunCommand || kind == uvUnresolvedLauncher
		}
		if !isTarget {
			// Builtin options and expansions can mutate the parent shell even
			// when the command itself imports no project code.
			for _, word := range words {
				if word == dynamicWord {
					unprovenSharedPreparation = true
				}
			}
			if name == "printf" && executable+1 < len(words) && strings.HasPrefix(words[executable+1], "-v") {
				unprovenSharedPreparation = true
			}
			_, _, imports := classifyShellCall("", "", call)
			first, literal := literalWord(call.Args[0])
			safePreparation := false
			switch filepath.Base(first) {
			case "true", "false", ":", "echo", "printf":
				safePreparation = true
			}
			if len(call.Assigns) > 0 || !literal || !safePreparation || imports {
				precedingScopeChange = true
			}
			continue
		}
		if selected != nil {
			prefix := sharedLockedProjectPrefix(command, candidate, words, executable)
			if callErr != nil || unsafeScope || hasRedirection || unprovenSharedPreparation || precedingScopeChange || prefix == "" ||
				prefix != sharedLockedProjectPrefix(command, selected, selectedWords, selectedExecutable) {
				return candidate, words, executable, errors.New("multiple Python execution steps have unresolved interpreter scope")
			}
			continue
		}
		if unsafeScope || precedingScopeChange {
			return candidate, words, executable, errors.New("cannot safely reproduce compound interpreter scope")
		}
		if callErr != nil {
			return candidate, words, executable, callErr
		}
		selected, selectedWords, selectedExecutable = candidate, words, executable
	}
	return selected, selectedWords, selectedExecutable, nil
}

func parseSimpleShellInvocation(call *syntax.CallExpr) (*syntax.CallExpr, []string, int, error) {
	if len(call.Args) == 0 {
		return nil, nil, 0, nil
	}
	words := make([]string, len(call.Args))
	for i, arg := range call.Args {
		word, ok := literalWord(arg)
		if !ok {
			word = dynamicWord
		}
		words[i] = word
	}
	executable := 0
	for executable < len(words) {
		if shellAssignmentWord(call.Args[executable]) {
			executable++
			continue
		}
		wrapper := filepath.Base(words[executable])
		if !commandWrappers[wrapper] {
			break
		}
		executable++
		for executable < len(words) && strings.HasPrefix(words[executable], "-") {
			option := words[executable]
			executable++
			if option == "--" {
				break
			}
			if wrapper != "env" {
				return nil, nil, 0, errors.New("cannot safely reproduce command-wrapper options")
			}
			switch {
			case option == "-i" || option == "--ignore-environment":
			case option == "-u" || option == "--unset":
				executable++
			case strings.HasPrefix(option, "--unset="):
			default:
				return nil, nil, 0, errors.New("cannot safely reproduce environment-wrapper options")
			}
		}
	}
	if executable >= len(words) {
		return nil, nil, 0, nil
	}
	return call, words, executable, nil
}

// invocationWords reconstructs only the selected command's assignments and
// arguments. Redirect nodes are intentionally absent: probes must never open
// workload output targets. Original word source preserves safe quoting and
// parameter expansions without copying preceding compound-command text.
func invocationWords(source string, call *syntax.CallExpr, last int) string {
	parts := make([]string, 0, len(call.Assigns)+last+1)
	for _, assign := range call.Assigns {
		parts = append(parts, source[assign.Pos().Offset():assign.End().Offset()])
	}
	if last >= len(call.Args) {
		last = len(call.Args) - 1
	}
	for _, arg := range call.Args[:last+1] {
		parts = append(parts, source[arg.Pos().Offset():arg.End().Offset()])
	}
	return strings.Join(parts, " ")
}

func shellWord(s string) string {
	if s == "" {
		return "''"
	}
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

func shellAssignmentWord(word *syntax.Word) bool {
	if len(word.Parts) == 0 {
		return false
	}
	lit, ok := word.Parts[0].(*syntax.Lit)
	return ok && isShellAssignment(lit.Value)
}

func safeInvocationPrefix(call *syntax.CallExpr, end int) bool {
	safe := true
	check := func(node syntax.Node) bool {
		switch node.(type) {
		case *syntax.CmdSubst, *syntax.ProcSubst:
			safe = false
			return false
		}
		return true
	}
	for _, assign := range call.Assigns {
		if assign.Array != nil || assign.Index != nil {
			return false
		}
		syntax.Walk(assign, check)
	}
	for _, arg := range call.Args[:end] {
		for _, part := range arg.Parts {
			switch part := part.(type) {
			case *syntax.Lit:
				if strings.ContainsAny(part.Value, "*?[]{") {
					return false
				}
			case *syntax.SglQuoted, *syntax.DblQuoted:
			default:
				return false
			}
		}
		syntax.Walk(arg, check)
	}
	return safe
}

// dynamicWord stands in for a shell word containing an expansion or
// substitution. It never names a known option, tool, or script.
const dynamicWord = "\x00"

// uvInvocation classifies what a uv command line runs.
type uvInvocation int

const (
	// uvNoProjectPython is a uv operation that runs no user Python in the
	// project environment: uv sync, uv pip, uv lock, or a tool running in
	// uv's isolated tool environment.
	uvNoProjectPython uvInvocation = iota
	// uvRunCommand is a `uv run`, invoked directly or through the pinned uv
	// tool launcher; its target decides which environment owns the step.
	uvRunCommand
	// uvUnresolvedLauncher may start project Python, but its mode, global
	// options or tool launcher are not proven. Ownership stays unknown.
	uvUnresolvedLauncher
)

// classifyUVInvocation classifies the words after the uv executable. For
// uvRunCommand it also returns the words after `run`. The only tool launcher
// unwrapped is the exact pinned form `uv tool run --from uv==X.Y.Z uv ...`,
// which runs that uv release with the remaining arguments.
func classifyUVInvocation(words []string) (uvInvocation, []string) {
	if len(words) > 0 && words[0] == "run" {
		return uvRunCommand, words[1:]
	}
	if len(words) > 0 && (words[0] == dynamicWord || strings.HasPrefix(words[0], "-")) {
		return uvUnresolvedLauncher, nil
	}
	if len(words) < 2 || words[0] != "tool" || words[1] != "run" {
		return uvNoProjectPython, nil
	}
	return classifyUVToolInvocation(words[2:])
}

func classifyUVToolInvocation(tool []string) (uvInvocation, []string) {
	if len(tool) >= 3 && tool[0] == "--from" && pinnedUVTool(tool[1]) && filepath.Base(tool[2]) == "uv" {
		return classifyUVInvocation(tool[3:])
	}
	for _, word := range tool {
		if word == dynamicWord || filepath.Base(word) == "uv" {
			return uvUnresolvedLauncher, nil
		}
	}
	return uvNoProjectPython, nil
}

func pinnedUVTool(spec string) bool {
	version, ok := strings.CutPrefix(spec, "uv==")
	if !ok || version == "" {
		return false
	}
	part := 0
	for _, r := range version {
		if r >= '0' && r <= '9' {
			part++
			continue
		}
		if r == '.' && part > 0 {
			part = 0
			continue
		}
		return false
	}
	return part > 0
}

// uvRunTarget returns the command or script that `uv run` executes, given the
// unquoted words after `uv run`: the first word after uv's own options.
func uvRunTarget(words []string) string {
	i := uvRunTargetIndex(words)
	if i >= len(words) {
		return ""
	}
	return words[i]
}

func uvRunTargetIndex(words []string) int {
	i := 0
	for i < len(words) {
		word := words[i]
		if word == "--" {
			i++
			break
		}
		if !strings.HasPrefix(word, "-") {
			break
		}
		if uvRunOptionTakesValue(word) && !strings.Contains(word, "=") {
			i += 2
			continue
		}
		i++
	}
	return i
}

func trimShellToken(token string) string {
	return strings.Trim(token, `"'`)
}

func isShellAssignment(token string) bool {
	token = trimShellToken(token)
	name, _, ok := strings.Cut(token, "=")
	if !ok || name == "" {
		return false
	}
	for i, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

func uvRunOptionTakesValue(option string) bool {
	option = strings.SplitN(option, "=", 2)[0]
	switch option {
	case "-p", "--python",
		"--with", "--with-editable", "--with-requirements",
		"--constraints", "--overrides", "--env-file",
		"--index", "--default-index", "--index-strategy",
		"--keyring-provider", "--resolution", "--prerelease",
		"--fork-strategy", "--exclude-newer", "--link-mode",
		"--compile-bytecode-timeout", "--python-platform",
		"--python-version", "--python-preference", "--config-file",
		"--directory", "--project", "--package", "--group", "--no-group",
		"--only-group", "--extra", "--no-extra", "--index-url",
		"--extra-index-url", "--find-links", "--cache-dir":
		return true
	default:
		return false
	}
}

// selectedPythonScripts attributes literal script operands to execution steps,
// rather than treating arbitrary .py arguments of external tools as sources.
func selectedPythonScripts(command string) map[string]bool {
	selected := map[string]bool{}
	file, err := syntax.NewParser().Parse(strings.NewReader(commandintent.Submitted(command)), "")
	if err != nil {
		return selected
	}
	syntax.Walk(file, func(node syntax.Node) bool {
		call, ok := node.(*syntax.CallExpr)
		if !ok {
			return true
		}
		_, words, exe, err := parseSimpleShellInvocation(call)
		if err != nil || exe >= len(words) {
			return true
		}
		name := filepath.Base(words[exe])
		args := words[exe+1:]
		if strings.HasSuffix(name, ".py") {
			selected[filepath.Clean(words[exe])] = true
			return true
		}
		if name == "uv" {
			kind, run := classifyUVInvocation(args)
			if kind != uvRunCommand {
				return true
			}
			i := uvRunTargetIndex(run)
			if i >= len(run) {
				return true
			}
			for _, opt := range run[:i] {
				if opt == "-m" || opt == "--module" {
					return true
				}
			}
			args = run[i:]
			if len(args) > 0 && isPythonLauncherName(filepath.Base(args[0])) {
				args = args[1:]
			} else {
				if len(args) > 0 && strings.HasSuffix(args[0], ".py") {
					selected[filepath.Clean(args[0])] = true
				}
				return true
			}
		} else if !isPythonLauncherName(name) {
			return true
		}
		for i := 0; i < len(args); i++ {
			w := args[i]
			if w == "-m" || w == "-c" || w == "-" {
				break
			}
			if w == "-W" || w == "-X" {
				i++
				continue
			}
			if w == "--" {
				continue
			}
			if strings.HasPrefix(w, "-") {
				continue
			}
			if strings.HasSuffix(w, ".py") {
				selected[filepath.Clean(w)] = true
			}
			break
		}
		return true
	})
	return selected
}
