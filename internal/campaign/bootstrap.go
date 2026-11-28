package campaign

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
)

// BootstrapManifest describes everything an instance needs to self-start.
type BootstrapManifest struct {
	AgentR2Key         string          // R2 key for the agent binary
	Sources            []SourceMapping // source tarballs to extract
	Image              string          // Docker image (context only; environment setup now runs per attempt in the runner)
	DonorMode          bool            // download caches and write ready marker, no wrapper
	HFModels           []string        // HF model IDs to pre-download before jobs run
	HFDatasets         []string        // HF dataset IDs to pre-download before jobs run
	HFFiles            []string        // canonical hf-file IDs (ORG/REPO@rev/path) to pre-download before jobs run
	DonorID            string          // provider instance ID (for R2 ready marker key)
	DBInstanceID       int64           // DB cloud_instances.id for R2 stage markers
	MaxTimeSeconds     int             // instance time budget (0 = unlimited)
	GracePeriodSeconds int             // grace period after job failure (0 = disabled)
	AgentForeground    bool            // run agent as the container command instead of backgrounding it
	// AdmissionProvider requires launcher acceptance of this exact runtime
	// provider ID before downloading assets or starting the agent.
	AdmissionProvider cloud.Provider
	// SelfDestructCmd destroys the instance via provider-injected
	// credentials; it carries a provider API key and must never be echoed.
	// Empty disables the bootstrap's on-instance self-destruction.
	SelfDestructCmd string
	// ReadyDeadlineSeconds bounds the worker-agent ready wait for ordinary launches.
	// ReadyDeadlineUnix is the absolute speculative cohort deadline, measured
	// from bootstrap start so downloads and setup consume the same budget.
	ReadyDeadlineSeconds int
	ReadyDeadlineUnix    int64
}

// SourceMapping maps an R2 key to a target directory on the instance.
type SourceMapping struct {
	R2Key     string // e.g. "sources/sha256abc.tar.gz"
	RemoteDir string // exact-attempt root dir, e.g. "/workspace/.weft/attempts/job-7-run-70/my-project"
	LocalDir  string // local source directory, used to read the project uv.lock
	Blobs     []dataplane.SourceBlob
}

// writeStageMarker emits a bash command to write a bootstrap stage marker
// through the _weft_mark_stage helper, which retries the rcat and swallows
// failure so a transient R2 5xx cannot abort the bootstrap under set -e.
// Markers are advisory; see lab-notebook EXP-021.
func writeStageMarker(b *strings.Builder, instanceID int64, stage string) {
	if instanceID == 0 {
		return
	}
	b.WriteString(fmt.Sprintf(
		"_weft_mark_stage %d %q\n",
		instanceID, stage,
	))
}

// writeStageHelper emits the bash function that all stage-marker writes go
// through. It retries a small number of times to ride out brief R2 hiccups,
// then unconditionally returns success so the caller cannot abort the
// bootstrap on a marker-write failure.
func writeStageHelper(b *strings.Builder) {
	b.WriteString(`_weft_mark_stage() {
  # Best-effort bootstrap stage marker: retry briefly, then give up cleanly.
  # Markers are advisory; bootstrap must continue even if R2 is flaking.
  local _id="$1" _stage="$2" _i
  for _i in 1 2 3 4 5; do
    if echo "${_stage}" | _weft_trace_run bootstrap-marker-publish "$_i" timeout --kill-after=5s 10s rclone rcat --retries 1 --low-level-retries 1 "r2:${R2_BUCKET}/bootstrap/${_id}/stage"; then
      return 0
    fi
    sleep 2
  done
  echo "weft: failed to write stage marker '${_stage}' after retries (continuing)" >&2
  return 0
}

`)
}

func writeAbsoluteReadyDeadlineWatchdog(b *strings.Builder, manifest BootstrapManifest) {
	if manifest.ReadyDeadlineUnix <= 0 || manifest.SelfDestructCmd == "" {
		return
	}
	b.WriteString(fmt.Sprintf("rm -f %s\n", cloud.AgentReadyFile))
	stageFailure := ""
	if manifest.DBInstanceID > 0 {
		stageFailure = fmt.Sprintf("_weft_mark_stage %d \"failed:agent-not-ready\" >/dev/null 2>&1 || true\n", manifest.DBInstanceID)
	}
	b.WriteString(fmt.Sprintf(`(
  while [ ! -f %s ]; do
    _now=$(date +%%s 2>/dev/null) || _now=0
    if [ "$_now" -ge %d ]; then
      %s      _weft_self_destruct || true
      exit 0
    fi
    _remaining=$((%d - _now))
    [ "$_remaining" -le 5 ] || _remaining=5
    sleep "$_remaining"
  done
) </dev/null >>/tmp/weft-ready-deadline.log 2>&1 &
`, cloud.AgentReadyFile, manifest.ReadyDeadlineUnix, stageFailure, manifest.ReadyDeadlineUnix))
}

// GenerateBootstrapScript produces a bash script that downloads assets from R2
// and starts the wrapper. The script uses R2_BUCKET env var (set via --env).
func GenerateBootstrapScript(manifest BootstrapManifest) string {
	var b strings.Builder
	b.WriteString("#!/bin/bash\nset -Eeuo pipefail\n\n")
	b.WriteString(fmt.Sprintf("export %s=%q\n", cloud.AdmissionProviderEnv, manifest.AdmissionProvider))

	// Ensure uv and rclone are in PATH
	b.WriteString("export PATH=\"$HOME/.local/bin:$PATH\"\n\n")
	b.WriteString("# Keep large dependency and model caches on the rented data volume.\n")
	b.WriteString("mkdir -p /workspace/.cache/huggingface /workspace/.cache/uv\n")
	b.WriteString("export XDG_CACHE_HOME=/workspace/.cache\n")
	b.WriteString("export HF_HOME=/workspace/.cache/huggingface\n")
	b.WriteString("export HF_HUB_CACHE=/workspace/.cache/huggingface/hub\n")
	b.WriteString("export HUGGINGFACE_HUB_CACHE=/workspace/.cache/huggingface/hub\n")
	b.WriteString("export UV_CACHE_DIR=/workspace/.cache/uv\n\n")
	writeStageHelper(&b)
	b.WriteString(cloud.StartupTraceShellHelpers())
	b.WriteString("\n_weft_trace_init\n\n")
	writeFailureTrap(&b, manifest.DBInstanceID, manifest.SelfDestructCmd)
	writeAbsoluteReadyDeadlineWatchdog(&b, manifest)
	writeStartupAdmissionGate(&b, manifest)
	writeHFDownloadHelpers(&b)

	// Download and install agent binary
	b.WriteString("# Install agent binary\n")
	writeStageMarker(&b, manifest.DBInstanceID, "agent_installing")
	b.WriteString(fmt.Sprintf(
		"_weft_trace_run %s - rclone copyto \"r2:$R2_BUCKET/%s\" /usr/local/bin/weft-agent\n",
		cloud.StartupTraceStepAgentInstall,
		manifest.AgentR2Key,
	))
	b.WriteString("chmod +x /usr/local/bin/weft-agent\n")
	writeStageMarker(&b, manifest.DBInstanceID, "agent_installed")
	b.WriteString("\n")

	// Download and extract source tarballs
	sourceCount := len(manifest.Sources)
	if sourceCount > 0 {
		writeStageMarker(&b, manifest.DBInstanceID, fmt.Sprintf("sources_extracting:0/%d", sourceCount))
	}
	for i, src := range manifest.Sources {
		b.WriteString(fmt.Sprintf("# Extract source to %s\n", src.RemoteDir))
		b.WriteString(fmt.Sprintf("mkdir -p %q\n", src.RemoteDir))
		b.WriteString(fmt.Sprintf(
			"rclone copyto \"r2:$R2_BUCKET/%s\" /tmp/src.tar.gz\ntar xzf /tmp/src.tar.gz -C %q\nrm -f /tmp/src.tar.gz\n",
			src.R2Key, src.RemoteDir,
		))
		writeSourceBlobs(&b, src)
		writeStageMarker(&b, manifest.DBInstanceID, fmt.Sprintf("sources_extracting:%d/%d", i+1, sourceCount))
	}
	writeStageMarker(&b, manifest.DBInstanceID, "sources_extracted")
	b.WriteString("\n")

	if manifest.DonorMode {
		generateDonorBootstrapTail(&b, manifest)
	} else {
		writeStageMarker(&b, manifest.DBInstanceID, "starting_jobs")
		generateWorkerBootstrapTail(&b, manifest)
	}

	return b.String()
}

// writeStartupAdmissionGate separates early prerequisite publication from
// permission to execute. Provider identity prevents a leaked create attempt
// from consuming the acceptance intended for its replacement.
func writeStartupAdmissionGate(b *strings.Builder, manifest BootstrapManifest) {
	if manifest.AdmissionProvider == "" {
		return
	}
	providerID := ""
	if name := cloud.ProviderRuntimeIDEnv(manifest.AdmissionProvider); name != "" {
		providerID = "${" + name + ":-}"
	}
	b.WriteString(fmt.Sprintf(`_weft_admission_fail() {
  _weft_adm_now=$(date +%%s 2>/dev/null) || _weft_adm_now="${_weft_adm_start:-0}"
  _weft_adm_elapsed=$((_weft_adm_now - ${_weft_adm_start:-_weft_adm_now}))
  # A backward wall clock makes elapsed unknown: omit elapsed_s rather than
  # record a negative duration.
  [ "$_weft_adm_elapsed" -ge 0 ] || _weft_adm_elapsed=-
  case $1 in
    *tool-missing) _weft_adm_cat=not-found ;;
    *identity-mismatch) _weft_adm_cat=auth ;;
    *timeout) _weft_adm_cat=timeout ;;
    *) _weft_adm_cat=other ;;
  esac
  _weft_trace_event admission-wait end - "$_weft_adm_elapsed" 1 "$_weft_adm_cat" -
  _weft_trace_flush terminal
  _weft_mark_stage %d "failed:$1"
  echo "weft: startup admission failed: $1" >&2
  _weft_self_destruct >/dev/null 2>&1 || true
  exit 1
}
_weft_trace_event admission-wait start - - - - -
_weft_trace_flush step
_weft_adm_start=$(date +%%s 2>/dev/null) || _weft_adm_start=0
command -v timeout >/dev/null || _weft_admission_fail launch-admission-timeout-tool-missing
_weft_runtime_id="%s"
[ -n "$_weft_runtime_id" ] || _weft_admission_fail launch-admission-identity-missing
_weft_expected_admission="%s:$_weft_runtime_id"
_weft_mark_stage %d launch_admission_waiting
_weft_admission_deadline=$((SECONDS + %d))
_weft_admitted=0
while [ "$SECONDS" -lt "$_weft_admission_deadline" ]; do
  _weft_remaining=$((_weft_admission_deadline - SECONDS))
  [ "$_weft_remaining" -gt 0 ] || break
  [ "$_weft_remaining" -le 25 ] || _weft_remaining=25
  if _weft_acceptance=$(timeout --kill-after=5s "${_weft_remaining}s" rclone cat --contimeout 10s --timeout 10s --retries 1 --low-level-retries 1 "r2:$R2_BUCKET/%s"); then
    if [ "$_weft_acceptance" = "$_weft_expected_admission" ]; then
      _weft_admitted=1
      break
    fi
    [ -z "$_weft_acceptance" ] || _weft_admission_fail launch-admission-identity-mismatch
  fi
  _weft_remaining=$((_weft_admission_deadline - SECONDS))
  [ "$_weft_remaining" -gt 0 ] || break
  [ "$_weft_remaining" -le 5 ] || _weft_remaining=5
  sleep "$_weft_remaining"
done
[ "$_weft_admitted" = 1 ] || _weft_admission_fail launch-admission-timeout
_weft_adm_now=$(date +%%s 2>/dev/null) || _weft_adm_now=$_weft_adm_start
_weft_adm_elapsed=$((_weft_adm_now - _weft_adm_start))
# A backward wall clock makes elapsed unknown: omit elapsed_s rather than
# record a negative duration.
[ "$_weft_adm_elapsed" -ge 0 ] || _weft_adm_elapsed=-
_weft_trace_event admission-wait end - "$_weft_adm_elapsed" 0 - -
_weft_mark_stage %d launch_admitted

`, manifest.DBInstanceID, providerID, manifest.AdmissionProvider, manifest.DBInstanceID,
		max(1, manifest.ReadyDeadlineSeconds), controlplane.InstanceStartupAccepted(manifest.DBInstanceID), manifest.DBInstanceID))
}

// writeSourceBlobs emits bash commands to batch download, place, and verify
// content-addressed source blobs for a source mapping.
func writeSourceBlobs(b *strings.Builder, src SourceMapping) {
	if len(src.Blobs) == 0 {
		return
	}
	b.WriteString(fmt.Sprintf("# Materialize source blobs for %s\n", src.RemoteDir))
	stagePattern := filepath.ToSlash(filepath.Join(src.RemoteDir, ".weft-blobs.XXXXXX"))
	b.WriteString(fmt.Sprintf("_blob_stage=$(mktemp -d %q)\n", stagePattern))
	b.WriteString("trap 'rm -rf \"${_blob_stage:-}\"' EXIT\n")

	// Count occurrences of each key to use `mv` on the last reference
	keyCount := make(map[string]int, len(src.Blobs))
	for _, blob := range src.Blobs {
		keyCount[blob.R2Key]++
	}

	// Deduplicate R2 keys for batch download
	seenKeys := make(map[string]struct{}, len(src.Blobs))
	var uniqueKeys []string
	for _, blob := range src.Blobs {
		if _, ok := seenKeys[blob.R2Key]; !ok {
			seenKeys[blob.R2Key] = struct{}{}
			uniqueKeys = append(uniqueKeys, blob.R2Key)
		}
	}

	b.WriteString("cat <<'EOF' > \"$_blob_stage/files-from.txt\"\n")
	for _, key := range uniqueKeys {
		b.WriteString(key)
		b.WriteString("\n")
	}
	b.WriteString("EOF\n")

	b.WriteString("if ! rclone copy \"r2:$R2_BUCKET\" \"$_blob_stage\" --files-from \"$_blob_stage/files-from.txt\"; then\n")
	b.WriteString("  echo \"weft: batch blob copy failed; falling back to individual download\" >&2\n")
	b.WriteString("  while IFS= read -r _blob_key; do\n")
	b.WriteString("    [ -n \"$_blob_key\" ] || continue\n")
	b.WriteString("    mkdir -p \"$_blob_stage/$(dirname \"$_blob_key\")\"\n")
	b.WriteString("    rclone copyto \"r2:$R2_BUCKET/$_blob_key\" \"$_blob_stage/$_blob_key\"\n")
	b.WriteString("  done < \"$_blob_stage/files-from.txt\"\n")
	b.WriteString("fi\n")

	b.WriteString("while IFS=$'\\t' read -r _action _blob_key _target; do\n")
	b.WriteString("  [ -n \"$_blob_key\" ] || continue\n")
	b.WriteString("  mkdir -p \"$(dirname \"$_target\")\"\n")
	b.WriteString("  \"$_action\" \"$_blob_stage/$_blob_key\" \"$_target\"\n")
	b.WriteString("done <<'EOF'\n")
	seenCount := make(map[string]int, len(src.Blobs))
	for _, blob := range src.Blobs {
		seenCount[blob.R2Key]++
		action := "cp"
		if seenCount[blob.R2Key] == keyCount[blob.R2Key] {
			action = "mv"
		}
		target := filepath.ToSlash(filepath.Join(src.RemoteDir, filepath.FromSlash(blob.RelPath)))
		b.WriteString(fmt.Sprintf("%s\t%s\t%s\n", action, blob.R2Key, target))
	}
	b.WriteString("EOF\n")

	b.WriteString("sha256sum -c - <<'EOF'\n")
	for _, blob := range src.Blobs {
		target := filepath.ToSlash(filepath.Join(src.RemoteDir, filepath.FromSlash(blob.RelPath)))
		b.WriteString(fmt.Sprintf("%s  %s\n", blob.SHA256, target))
	}
	b.WriteString("EOF\n")

	b.WriteString("rm -rf \"$_blob_stage\"\n")
	b.WriteString("trap - EXIT\n")
}

// writeHFDownloads emits bash commands to pre-download declared HF assets.
// Whole-repo assets (hf:/hf-dataset:) go through hf_download; exact pinned
// files (hf-file:) go through hf_file_download, which stages only the
// requested filename at the pinned revision via hf_hub_download.
func writeHFDownloads(b *strings.Builder, models, datasets, files []string, instanceID int64) {
	total := len(models) + len(datasets) + len(files)
	if total == 0 {
		return
	}
	b.WriteString("# Download HF assets\n")
	writeStageMarker(b, instanceID, "hf_tool_installing")
	b.WriteString("ensure_hf_download_tool\n")
	b.WriteString("hf_validate_token\n")
	writeStageMarker(b, instanceID, "hf_tool_installed")
	b.WriteString("_hf_done=0\n")
	b.WriteString(fmt.Sprintf("_hf_total=%d\n", total))
	writeStageMarker(b, instanceID, "downloading_hf:${_hf_done}/${_hf_total}")
	// Validate before staging anything: a malformed exact-file ref aborts
	// the bootstrap up front instead of after a partial stage.
	for _, fileID := range files {
		if _, err := dataloc.ParseHFFileRef(fileID); err != nil {
			message := fmt.Sprintf("weft: invalid exact-file HF input hf-file:%s: %v", fileID, err)
			b.WriteString(fmt.Sprintf("printf '%%s\\n' %s >&2\n", dataloc.ShellQuoteSingle(message)))
			b.WriteString("exit 78\n")
			return
		}
	}
	for _, model := range models {
		b.WriteString(fmt.Sprintf("echo 'Downloading HF model: %s'\n", model))
		b.WriteString(fmt.Sprintf("hf_download model %q\n", model))
		b.WriteString("_hf_done=$((_hf_done + 1))\n")
		writeStageMarker(b, instanceID, "downloading_hf:${_hf_done}/${_hf_total}")
	}
	for _, dataset := range datasets {
		b.WriteString(fmt.Sprintf("echo 'Downloading HF dataset: %s'\n", dataset))
		b.WriteString(fmt.Sprintf("hf_download dataset %q\n", dataset))
		b.WriteString("_hf_done=$((_hf_done + 1))\n")
		writeStageMarker(b, instanceID, "downloading_hf:${_hf_done}/${_hf_total}")
	}
	for _, fileID := range files {
		// The ID is canonical (ParseAssetRef normalizes the revision hex)
		// and was validated above.
		ref, err := dataloc.ParseHFFileRef(fileID)
		if err != nil {
			message := fmt.Sprintf("weft: invalid exact-file HF input hf-file:%s: %v", fileID, err)
			b.WriteString(fmt.Sprintf("printf '%%s\\n' %s >&2\n", dataloc.ShellQuoteSingle(message)))
			b.WriteString("exit 78\n")
			continue
		}
		b.WriteString(fmt.Sprintf("echo 'Downloading HF file: %s'\n", ref.ID()))
		b.WriteString(fmt.Sprintf("_staged=$(hf_file_download %s %s %s) || exit $?\n",
			dataloc.ShellQuoteSingle(ref.RepoID),
			dataloc.ShellQuoteSingle(ref.Path),
			dataloc.ShellQuoteSingle(ref.Revision)))
		b.WriteString("echo \"staged: $_staged\"\n")
		b.WriteString("_hf_done=$((_hf_done + 1))\n")
		writeStageMarker(b, instanceID, "downloading_hf:${_hf_done}/${_hf_total}")
	}
	b.WriteString("\n")

	// Repair broken HF symlinks (known issue with huggingface_hub cache layout)
	b.WriteString("# Repair broken HF symlinks\n")
	b.WriteString(`find "${HF_HOME:-/root/.cache/huggingface}" -type l ! -exec test -e {} \; -delete 2>/dev/null || true` + "\n\n")
}

func writeFailureTrap(b *strings.Builder, instanceID int64, selfDestructCmd string) {
	if instanceID == 0 && selfDestructCmd == "" {
		return
	}
	// A bootstrap that hit ERR will never start an agent, so when a
	// self-destruct command is set the trap destroys the instance after
	// marking the failed stage. Trailing `exit ${_weft_rc}` keeps the
	// original failure code even if the destroy call fails.
	//
	// The command is defined once as a function and called by name: it
	// carries its own single quotes (vast.ai's quoted key and curl format),
	// so splicing it into the single-quoted trap body splits the trap into
	// several arguments, and `trap` then fails with "invalid signal
	// specification" — fatal under `set -e`.
	if selfDestructCmd != "" {
		b.WriteString("_weft_self_destruct() {\n" + selfDestructCmd + "\n}\n")
	}
	b.WriteString("trap '_weft_rc=$?; ")
	if instanceID != 0 {
		b.WriteString(fmt.Sprintf("_weft_mark_stage %d \"failed:${_weft_rc}\" >/dev/null 2>&1 || true; ", instanceID))
	}
	// Flush the trace before any self-destruction so the terminal record
	// has the best chance of arriving (bounded; single per launch chain).
	b.WriteString("_weft_trace_flush terminal >/dev/null 2>&1 || true; ")
	if selfDestructCmd != "" {
		b.WriteString("_weft_self_destruct >/dev/null 2>&1 || true; ")
	}
	b.WriteString("exit ${_weft_rc}' ERR\n\n")
}

// writeHFDownloadHelpers emits the shared dataloc HF shell layer: the
// install/verify helpers plus the hf_download and hf_file_download functions,
// the same definitions the agent's setup prewarm runs (wb307) so an install
// is always paired with a reachable execution environment.
func writeHFDownloadHelpers(b *strings.Builder) {
	b.WriteString(dataloc.HFDownloadSetupShellFunc())
	b.WriteString(dataloc.HFDownloadShellFunc())
	b.WriteString(dataloc.HFFileDownloadShellFunc())
}

// generateDonorBootstrapTail generates the donor-specific portion:
// stages the donor's project checkout, downloads HF models, writes the ready
// marker to R2. The donor runs no uv sync: every physical attempt
// materializes its environment from its own private uv cache (the agent's
// attempt environment guard), so nothing on a worker could consume a
// donor-warmed uv cache, and preparing one would only spend donor time and
// disk. HF assets remain the donor's purpose: the shared HF cache is the one
// cache worker attempts still consume.
func generateDonorBootstrapTail(b *strings.Builder, manifest BootstrapManifest) {
	writeHFDownloads(b, manifest.HFModels, manifest.HFDatasets, manifest.HFFiles, manifest.DBInstanceID)

	writeStageMarker(b, manifest.DBInstanceID, "ready")

	// Write ready marker to R2
	b.WriteString("# Signal readiness to Weft\n")
	b.WriteString(fmt.Sprintf(
		"_weft_publish_ready() {\n  echo 'ready' | rclone rcat \"r2:$R2_BUCKET/donor/%s/.ready\"\n}\n",
		manifest.DonorID,
	))
	b.WriteString(fmt.Sprintf("_weft_trace_run %s - _weft_publish_ready\n", cloud.StartupTraceStepReadyMarkerPublish))
	b.WriteString("echo 'Donor ready'\n")
	// Successful completion: the single terminal flush uploads the final
	// trace (bounded; no-op when a terminal flush already happened).
	b.WriteString("_weft_trace_flush terminal || true\n")
}

// generateWorkerBootstrapTail generates the worker-specific portion:
// launches weft-agent run-instance via nohup.
func generateWorkerBootstrapTail(b *strings.Builder, manifest BootstrapManifest) {
	b.WriteString("# Launch instance agent\n")
	writeStageMarker(b, manifest.DBInstanceID, "agent_starting")
	// The agent-start checkpoint must reach the sink before the launch
	// itself; in foreground mode the exec below replaces this shell, so the
	// (bounded) terminal flush happens before it and the step's end stays
	// unobserved by design.
	b.WriteString(fmt.Sprintf("_weft_trace_event %s start - - - - -\n", cloud.StartupTraceStepAgentStart))
	b.WriteString("_weft_trace_flush step || true\n")
	if manifest.SelfDestructCmd != "" && manifest.ReadyDeadlineSeconds > 0 && manifest.ReadyDeadlineUnix <= 0 {
		// Ready deadline (ADR 0029): if the agent has not written its ready
		// file within the bootstrap terminate threshold, no agent will ever
		// run, so mark the stage and destroy the instance. Started before
		// the agent launch line and detached from the script's
		// stdin/stdout so it survives the `exec` used in foreground mode.
		// The ready file lives on the instance disk and survives a container
		// restart; a stale one would disarm this deadline on the next boot.
		b.WriteString(fmt.Sprintf("rm -f %s\n", cloud.AgentReadyFile))
		b.WriteString(fmt.Sprintf("(\n  sleep %d\n  if [ ! -f %s ]; then\n",
			manifest.ReadyDeadlineSeconds, cloud.AgentReadyFile))
		if manifest.DBInstanceID != 0 {
			b.WriteString(fmt.Sprintf("    _weft_mark_stage %d \"failed:agent-not-ready\" >/dev/null 2>&1 || true\n",
				manifest.DBInstanceID))
		}
		b.WriteString("    _weft_self_destruct || true\n")
		b.WriteString("  fi\n) </dev/null >>/tmp/weft-ready-deadline.log 2>&1 &\n")
	}
	if manifest.AgentForeground {
		// exec replaces this shell: flush the terminal record now (bounded),
		// then hand off. The end checkpoint is intentionally absent — a
		// missing end means completion unobserved, not proof of a hang.
		b.WriteString("_weft_trace_flush terminal || true\n")
		b.WriteString("exec ")
	} else {
		b.WriteString("nohup ")
	}
	b.WriteString(fmt.Sprintf("weft-agent run-instance"+
		" --r2-bucket=$R2_BUCKET"+
		" --instance-id=%d",
		manifest.DBInstanceID))

	if manifest.MaxTimeSeconds > 0 {
		b.WriteString(fmt.Sprintf(" --max-time=%ds", manifest.MaxTimeSeconds))
	}
	if manifest.GracePeriodSeconds > 0 {
		b.WriteString(fmt.Sprintf(" --grace-period=%ds", manifest.GracePeriodSeconds))
	}

	b.WriteString(" </dev/null >>/tmp/wrapper.log 2>&1")
	if !manifest.AgentForeground {
		b.WriteString(" &\n")
		// The launch call returned; record the end checkpoint and perform
		// the single bounded terminal flush for this launch chain.
		b.WriteString(fmt.Sprintf("_weft_trace_event %s end - - 0 - -\n", cloud.StartupTraceStepAgentStart))
		b.WriteString("_weft_trace_flush terminal || true\n")
	} else {
		b.WriteString("\n")
	}
}
