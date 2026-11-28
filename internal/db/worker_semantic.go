package db

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

const (
	AgentExecutionWorkerResultSchema  = "agent-execution.worker-result/v1"
	AgentReviewWorkerResultSchema     = "agent-review.worker-result/v2"
	WorkerResultStatusCompleted       = "completed"
	WorkerResultStatusPreflightFailed = "preflight_failed"
	WorkerResultStatusHarnessFailed   = "harness_failed"
	WorkerResultStatusEvidenceFailed  = "evidence_failed"
)

// CompletionSemanticOutcome carries a declared worker's semantic result
// separately from its factual process exit status. Invalid declared evidence
// fails closed; an undeclared worker has no semantic refinement.
type CompletionSemanticOutcome struct {
	DeclaredPath  string `json:"declared_path"`
	SchemaVersion string `json:"schema_version"`
	Status        string `json:"status"`
	Failure       string `json:"failure,omitempty"`
	Invalid       bool   `json:"invalid,omitempty"`
}

func (o *CompletionSemanticOutcome) Failed() bool {
	return o != nil && (o.Invalid || o.Status != WorkerResultStatusCompleted)
}

func (o *CompletionSemanticOutcome) FailureReason() string {
	if !o.Failed() {
		return ""
	}
	if !o.Invalid && o.Status == WorkerResultStatusHarnessFailed {
		return FailureReasonWorkerHarnessFailed
	}
	return FailureReasonWorkerResultFailed
}

// CaptureWorkerSemanticOutcome reads a declaration from .meta and validates
// its envelope in the runtime work directory before artifact publication.
func CaptureWorkerSemanticOutcome(metaPath, workDir string, startTimeUnix, endTimeUnix int64) *CompletionSemanticOutcome {
	declaredPath, declared := declaredWorkerResultPath(metaPath)
	if !declared {
		return nil
	}
	outcome := &CompletionSemanticOutcome{DeclaredPath: declaredPath}
	if declaredPath == "" || workDir == "" {
		outcome.Invalid = true
		outcome.Failure = "declared worker result path is not a literal workdir-relative path"
		return outcome
	}
	root, err := filepath.Abs(workDir)
	if err != nil {
		outcome.Invalid = true
		outcome.Failure = "cannot resolve worker workdir"
		return outcome
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		outcome.Invalid = true
		outcome.Failure = "cannot resolve worker workdir"
		return outcome
	}
	path := filepath.Join(root, filepath.FromSlash(declaredPath))
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		outcome.Invalid = true
		outcome.Failure = "declared worker result is missing"
		return outcome
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		outcome.Invalid = true
		outcome.Failure = "cannot resolve declared worker result"
		return outcome
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		outcome.Invalid = true
		outcome.Failure = "declared worker result resolves outside the workdir"
		return outcome
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		outcome.Invalid = true
		outcome.Failure = "declared worker result is missing"
		return outcome
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		outcome.Invalid = true
		outcome.Failure = "declared worker result is not JSON"
		return outcome
	}
	schema, _ := raw["schema_version"].(string)
	outcome.SchemaVersion = schema
	if schema != AgentExecutionWorkerResultSchema && schema != AgentReviewWorkerResultSchema {
		outcome.Invalid = true
		outcome.Failure = "unsupported worker result schema"
		return outcome
	}
	status, _ := raw["status"].(string)
	outcome.Status = status
	if status != WorkerResultStatusCompleted && status != WorkerResultStatusPreflightFailed && status != WorkerResultStatusHarnessFailed && status != WorkerResultStatusEvidenceFailed {
		outcome.Invalid = true
		outcome.Failure = "unknown worker result status"
		return outcome
	}
	if failure, ok := raw["failure"].(string); ok {
		outcome.Failure = failure
	}
	if strings.HasPrefix(declaredPath, ".agent-execution/results/") {
		expectedCallID := strings.TrimSuffix(filepath.Base(declaredPath), ".json")
		actualCallID, _ := raw["model_call_id"].(string)
		if expectedCallID == filepath.Base(declaredPath) || actualCallID != expectedCallID {
			outcome.Invalid = true
			outcome.Failure = "worker result model call does not match its declared attempt path"
			return outcome
		}
	}
	if invalid := validateWorkerResultContract(raw, schema, status); invalid != "" {
		outcome.Invalid = true
		outcome.Failure = invalid
		return outcome
	}
	startedAt, startedOK := jsonNumber(raw["started_at"])
	completedAt, completedOK := jsonNumber(raw["completed_at"])
	if !startedOK || !completedOK || completedAt < startedAt ||
		(startTimeUnix > 0 && startedAt < float64(startTimeUnix)) ||
		(endTimeUnix > 0 && completedAt > float64(endTimeUnix)+1) {
		outcome.Invalid = true
		outcome.Failure = "worker result is outside attempt time bounds"
	}
	return outcome
}

func validateWorkerResultContract(raw map[string]any, schema, state string) string {
	protocol, ok := jsonInteger(raw["worker_protocol_version"])
	if !ok {
		return "worker result protocol version must be an integer"
	}
	if schema == AgentExecutionWorkerResultSchema && protocol != 1 && protocol != 2 {
		return "agent-execution worker result has unsupported protocol version"
	}
	if schema == AgentReviewWorkerResultSchema && protocol != 6 {
		return "agent-review worker result has unsupported protocol version"
	}
	for _, field := range []string{"model_call_id", "provider", "worker_version", "worker_cwd"} {
		if value, ok := raw[field].(string); !ok || value == "" {
			return fmt.Sprintf("worker result %s must be a nonempty string", field)
		}
	}
	for _, field := range []string{"ctx_version", "session_id", "failure"} {
		if _, ok := raw[field].(string); !ok {
			return fmt.Sprintf("worker result %s must be a string", field)
		}
	}
	modelStarted, ok := raw["model_call_started"].(bool)
	if !ok {
		return "worker result model_call_started must be a boolean"
	}
	harness, ok := raw["harness"].(map[string]any)
	if !ok {
		return "worker result harness must be an object"
	}
	exitStatus, exitOK := jsonInteger(harness["exit_status"])
	if harness["exit_status"] == nil {
		exitOK = true
	}
	if !exitOK {
		return "worker result harness exit_status must be an integer or null"
	}
	for _, field := range []string{"stdout", "stderr"} {
		if _, ok := harness[field].(string); !ok {
			return fmt.Sprintf("worker result harness %s must be a string", field)
		}
	}
	provider, _ := raw["provider"].(string)
	session, _ := raw["session_id"].(string)
	ctxVersion, _ := raw["ctx_version"].(string)
	failure, _ := raw["failure"].(string)
	if evidence, present := raw["evidence"]; present && evidence != nil {
		e, ok := evidence.(map[string]any)
		if !ok {
			return "worker result evidence must be an object"
		}
		receipt, ok := e["import_receipt"].(map[string]any)
		if !ok {
			return "worker evidence must contain object receipt and transcript fields"
		}
		if _, ok := e["transcript"].(map[string]any); !ok {
			return "worker evidence must contain object receipt and transcript fields"
		}
		if version, ok := jsonInteger(receipt["schema_version"]); !ok || version != 2 {
			return "unsupported ctx import receipt schema"
		}
		if session == "" {
			return "worker evidence lacks its provider session identity"
		}
	}
	if native, present := raw["omp_evidence"]; present && native != nil {
		if _, ok := native.(map[string]any); !ok {
			return "OMP evidence must be an object"
		}
		if provider != "omp" {
			return "non-OMP result carries OMP evidence"
		}
	}
	if state == WorkerResultStatusCompleted {
		if harness["exit_status"] == nil || exitStatus != 0 {
			return "completed worker result reports a failed harness"
		}
		if !modelStarted {
			return "completed worker result denies that the model call started"
		}
		switch provider {
		case "codex":
			if raw["evidence"] == nil || session == "" || ctxVersion == "" {
				return "completed worker result lacks successful harness evidence"
			}
		case "omp":
			if raw["omp_evidence"] == nil {
				return "grounded OMP result lacks native evidence"
			}
		default:
			stdout, _ := harness["stdout"].(string)
			if strings.TrimSpace(stdout) == "" {
				return fmt.Sprintf("%s keeps no session, so a completed result must carry harness output", provider)
			}
			if raw["evidence"] != nil || session != "" {
				return fmt.Sprintf("%s keeps no session, so its result must carry no evidence", provider)
			}
		}
	}
	if state == WorkerResultStatusPreflightFailed && modelStarted {
		return "preflight failure claims that the model call started"
	}
	if state != WorkerResultStatusCompleted && strings.TrimSpace(failure) == "" {
		return "failed worker result lacks a diagnostic"
	}
	return ""
}

func jsonNumber(value any) (float64, bool) {
	v, ok := value.(float64)
	return v, ok
}

func jsonInteger(value any) (int, bool) {
	v, ok := value.(float64)
	if !ok {
		return 0, false
	}
	i := int(v)
	return i, float64(i) == v
}

// declaredWorkerResultPath recognizes a worker invocation only from parsed
// shell syntax, and accepts only literal command words for declaration fields.
func declaredWorkerResultPath(metaPath string) (string, bool) {
	data, err := os.ReadFile(metaPath)
	if err != nil {
		return "", false
	}
	command := metaValue(string(data), "command")
	argv, ok := workerCommandArgv(command)
	if !ok {
		return "", false
	}
	base := filepath.Base(argv[0])
	path := "outputs/agent-execution-worker-result.json"
	if base == "agent-review-worker" {
		path = "outputs/agent-review-worker-result.json"
	}
	modelCallID, expectedProtocol := "", ""
	explicitOutput := false
	for i := 2; i < len(argv); i++ {
		if argv[i] == "--" {
			break
		}
		flag, value, inline := strings.Cut(argv[i], "=")
		if flag != "--evidence-out" && flag != "--model-call-id" && flag != "--expect-protocol" {
			continue
		}
		if !inline {
			i++
			if i >= len(argv) || argv[i] == "--" {
				return "", true
			}
			value = argv[i]
		}
		switch flag {
		case "--evidence-out":
			path, explicitOutput = value, true
		case "--model-call-id":
			modelCallID = value
		case "--expect-protocol":
			expectedProtocol = value
		}
	}
	if base == "agent-execution-worker" {
		if expectedProtocol != "" && expectedProtocol != "1" && expectedProtocol != "2" {
			return "", true
		}
		if expectedProtocol == "2" || (expectedProtocol == "" && !explicitOutput && modelCallID != "") {
			if explicitOutput || len(modelCallID) == 0 || len(modelCallID) > 128 {
				return "", true
			}
			for i, c := range []byte(modelCallID) {
				if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (i > 0 && (c == '_' || c == '-'))) {
					return "", true
				}
			}
			path = ".agent-execution/results/" + modelCallID + ".json"
		}
	}
	path = filepath.ToSlash(filepath.Clean(path))
	if path == "." || path == ".." || strings.HasPrefix(path, "../") || strings.HasPrefix(path, "/") {
		return "", true
	}
	return path, true
}

func metaValue(content, key string) string {
	for _, line := range strings.Split(content, "\n") {
		if value, ok := strings.CutPrefix(line, key+"="); ok {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func workerCommandArgv(command string) ([]string, bool) {
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil {
		return nil, false
	}
	var result []string
	syntax.Walk(file, func(node syntax.Node) bool {
		if result != nil {
			return false
		}
		call, ok := node.(*syntax.CallExpr)
		if !ok || len(call.Args) < 2 {
			return true
		}
		name, literal := literalShellParts(call.Args[0].Parts)
		if !literal || (filepath.Base(name) != "agent-execution-worker" && filepath.Base(name) != "agent-review-worker") {
			return true
		}
		action, literal := literalShellParts(call.Args[1].Parts)
		if !literal || action != "execute" {
			return false
		}
		words := make([]string, len(call.Args))
		for i, arg := range call.Args {
			words[i], _ = literalShellParts(arg.Parts)
		}
		result = words
		return false
	})
	return result, result != nil
}

func literalShellParts(parts []syntax.WordPart) (string, bool) {
	var value strings.Builder
	for _, part := range parts {
		switch p := part.(type) {
		case *syntax.Lit:
			value.WriteString(p.Value)
		case *syntax.SglQuoted:
			value.WriteString(p.Value)
		case *syntax.DblQuoted:
			text, ok := literalShellParts(p.Parts)
			if !ok {
				return "", false
			}
			value.WriteString(text)
		default:
			return "", false
		}
	}
	return value.String(), true
}
