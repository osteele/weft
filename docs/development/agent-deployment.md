# Agent Deployment

The `weft-agent` binary runs on on-prem queue-runner hosts and cloud
instances. Deployment is normally automatic: `EnsureAgentUpToDate`
(`internal/agentdeploy/deploy.go`) compares local and remote agent versions
during source sync and job dispatch, deploys a matching build, and the queue
runner re-execs into the new binary while preserving pending and running job
state.

## Deploy to an edge host

weft's CLI deploys to edge hosts directly:

```bash
just deploy <host>           # or: weft queue update <host>
```

`weft queue update <host>`:

1. Deploys the current agent binary if the remote version differs
   (`EnsureAgentUpToDateWithOptions`), verifying the deployed binary by
   fingerprint before recording the deployment.
2. Probes the runner account's per-user LaunchAgent without modifying it.
   A loaded LaunchAgent owns startup; unknown probe results never establish
   absence. The explicit update path installs or refreshes the plist and loads
   it in `gui/<uid>`. Status itself never probes hosts.
3. For a fresh install, the current tmux runner receives a PID-fenced
   `handover_stop`; for an outdated loaded definition, that runner is stopped
   before the plist is replaced with `bootout` + `bootstrap`. Handover does not
   wait for running jobs to become idle. It cancels and clears preparations,
   preserves pending and Running state, and exits without signalling job process
   groups. The new runner recovers each Running attempt from its PID/PGID and
   wrapper status/completion files, then follows the normal completion and
   publication path. `KeepAlive` restarts unsuccessful exits but not a
   successful graceful stop.

On macOS, the queue runner is a per-user LaunchAgent at
`~/Library/LaunchAgents/com.osteele.weft.queue-runner.<queue>.plist`. It is
written and loaded by `weft queue update` as the runner account, mode 644; no
root install or operator command is required. The `gui/<uid>` launchd domain
exists when that account has an Aqua login session. Studio auto-logs in as the
runner account, so its LaunchAgent loads at boot; other macOS hosts need the runner
account to auto-login for boot-time startup. The plist deliberately omits
`LimitLoadToSessionType` so it is not excluded from Aqua sessions. Apple documents
that per-user agents are loaded when the user logs in, unlike system daemons,
which load during system initialization: [Creating Launch Daemons and Agents](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/CreatingLaunchdJobs.html).
If `launchctl bootstrap gui/<uid>` reports that the GUI domain is unavailable,
`weft queue update` records and reports `boot supervisor needs an auto-login GUI
session for <user>` and keeps the tmux runner. `weft host agent-status` shows
that cached state; an unobserved host remains `unknown`.

Periodic synchronization remains quiet: it probes ownership and may retain the
tmux fallback, but does not bootstrap or refresh a LaunchAgent. Linux runners
retain the existing tmux startup path; this does not imply Linux boot
persistence.

Hosts must be in the local inventory first (`weft host discover <hostname>`).

The runner takes an exclusive `flock` on `~/.cache/weft/queue/runner.lock`
after capturing inherited children. The ownership probe prevents a loaded
LaunchAgent from prompting any ensure path to start tmux; the flock also
serializes a runner already in transition. Job wrappers start in their own
process group (`Setpgid`), separate from the tmux pane's group, so the later
`tmux kill-session` cannot deliver its pane-group `SIGHUP` to in-flight jobs.
Their shell wrapper writes a status file on completion; the successor retains
the Running entries until that evidence and process-exit evidence permit
recovery. The lock descriptor is close-on-exec, so job processes and helpers
cannot inherit it and block a successor after the runner exits. During the
runner's own in-place restart, `execKeepingRunnerLock` holds the fork lock and
temporarily clears close-on-exec. The replacement verifies the inherited
descriptor's device/inode before reusing it and restores close-on-exec. This
preserves the flock across image replacement without passing it to job children.

To converge more than one host, pass `--all` (every inventory host) or
`--hosts a,b`. Every named host is attempted even if an earlier one fails, and
a per-host summary is printed. A host that could not be reached is reported
separately from one that failed to converge, and the exit status is non-zero if
any host did not converge.

## Verify what is deployed

```bash
weft host agent-status            # cached observations, no SSH or R2 requests
weft host agent-status --json     # same, versioned schema
```

It prints, per inventory host, the desired version for this checkout, the last
verified deployed version, the latest runner identity, the queue protocol
version, and how old each observation is.

`STATUS` and `LOCAL SOURCE` answer separate questions. `STATUS` describes the
host independently of the checkout running the command:

- `current` means the recent running identity matches the verified deployed
  identity and the runner protocol is compatible.
- `stale` means a recent runner identity differs from the verified deployment,
  the runner does not publish an agent version, or its protocol is older than
  required.
- `unknown` means the deployed binary has not been verified or required
  evidence is unavailable. `stale-observation` means the runner observation is
  old or has a future timestamp; it does not establish the version currently
  running. The `DETAIL` column explains the verdict.

`LOCAL SOURCE` compares this checkout's desired version with the verified
deployed version. If deployment has not been verified, it compares against the
observed running identity instead. It reports `matches`, `differs`, or
`unknown`; `differs` means deploying from this checkout would change the host,
not that the host deployment is broken. An unavailable desired version affects
`LOCAL SOURCE`, not `STATUS`. To verify a specific deployment when scripting,
compare `RUNNING` with the literal expected version rather than with the local
desired version.

The agent version is a content hash over `cmd/agent`'s transitive source
closure (`localAgentSourceVersion`, `internal/agentdeploy/version.go`), with
the jj or git commit id as a fallback. Changing any package the agent imports,
such as `internal/sync`, changes the desired version and can trigger a
redeploy, even when the resulting binary is byte-identical.

An identity that cannot be hashed is marked `vcs-` and names the jj or git
revision instead of the source bytes. Hashing uses `go list`, which may be
unavailable in a daemon's environment. A revision fallback and a source hash
can name the same tree differently, so their disagreement does not establish
a different build. `AgentVersionKindOf` keeps the identity kinds distinct:
when this checkout has a `vcs-` identity and the host has a source hash,
`LOCAL SOURCE` is `unknown`. `EnsureAgentUpToDate` leaves the verified binary
alone, and `weft queue update` explains why nothing was deployed. This prevents
a process with a weaker identity from replacing a verified deployment and
restarting its runner on every dispatch pass.

Do not verify a deployment by grepping the remote binary for strings. Go's
linker eliminates code that is unreachable from the binary's entry point, so
a symbol can be absent from `weft-agent` purely because the agent never calls
it, regardless of which source built it. A string search therefore reports
staleness that is not there. Compare versions instead: `weft host agent-status`,
or `weft-agent --version` on the host against a local `weft build-agents
--from-source`.

Deployment paths that record a failure persist it in local host-agent state
instead of leaving it only in the daemon log. The record
stores the attempted target fingerprint, a bounded latest error, attempt count,
failure time, and next retry time. The daemon's recovery worker reads persisted
failure hosts at startup and every 30 seconds, independently of active jobs and
queued payloads. It checks up to three hosts concurrently, oldest check first.
Automatic startup callers share a per-host deployment lock and persisted backoff.
A changed desired source fingerprint is eligible on the next check as a new
target. If installation succeeded but runner restart
failed, the next attempt retries the restart with the already-current binary.
Each failed recovery sets a new backoff boundary. Manual `weft queue update
<host>` still attempts immediately, subject to the per-host deployment lock.

An already-current, loaded LaunchAgent has a separate startup path. Errors
stopping a legacy runner or ensuring the supervised runner is started can return
without recording a deployment failure. The recovery worker skips hosts without
a persisted deployment error, so automatic retry is not guaranteed for these
startup failures; an operator retry may be needed.

Manual setup, queue update, full sync, and automatic recovery acquire the same
nonblocking advisory file lock before deployment. Ownership lasts through source
resolution, build, install, and runner start or restart, regardless of elapsed
time. Closing the lock or exiting the process releases it. Other hosts can deploy
independently.

Lock files live under `$XDG_STATE_HOME/weft/agent-deploy/` (by default,
`~/.local/state/weft/agent-deploy/`), with SHA-256 host identities as filenames.
CLI and daemon processes must use the same state directory. Files remain after
release; do not delete them while deployments may be running, since a process
could still hold a lock on the original file.

Healthy host scheduling does not resolve source fingerprints. Recovery checks
resolve source identity in worker goroutines only when a stored failure needs
a target comparison. Eligibility is checked again under the deployment lock;
source identity is not cached across checks.

Use `weft host agent-status`, `weft host list`, or `weft host doctor <host>` to
see the latest stored deployment failure and next retry. These commands report
cached facts; they do not infer that a host is healthy or current without the
verified deployed and running identities required by the agent-status contract.

## SSH accounts

Hosts without an `ssh_user` override in `~/.config/weft/config.toml` resolve
through the user's `~/.ssh/config` entry for the host name. Give a host a
dedicated worker account with:

```toml
[hosts.studio]
ssh_user = "agent"
ssh_identity_file = "~/.ssh/agent_studio_ed25519"
```

Deploys always target the configured worker account and never the personal
login on the same host. studio is configured this way: weft operations target
`agent@studio` with a dedicated identity file, never the personal account.

## Key files

- `internal/agentdeploy/deploy.go` — `EnsureAgentUpToDate`: compare, deploy,
  verify.
- `internal/agentdeploy/build.go` — `EnsureBuilt`, local build cache at
  `~/Library/Caches/weft/builds-v3/<version>/<os>-<arch>/weft-agent`
  (platform `os.UserCacheDir()`). See "Local agent build cache" below.
- `internal/agentdeploy/version.go` — `LocalAgentVersionForTarget`;
  source-checkout executables hash the agent inputs, while installed
  executables use the adjacent `.agent-version.json` identity for targets
  recorded as prepared.
- Remote binary path: `~/.cache/weft/bin/weft-agent`.

## Building agent binaries

`just build` and `just install` prewarm both `darwin-arm64` (local/Studio) and
`linux-amd64` agent binaries from source. `just install` records both targets
beside the installed CLI, so that CLI can resolve its agent fingerprint when
run outside the source checkout. If no source checkout can be resolved, a target
missing from the executable-bound sidecar is unavailable. When source is
available, a missing, invalid, or target-incomplete installed identity falls back
to the source fingerprint. After installing, the recipe asks the installed CLI to
upload that exact `linux-amd64` agent to R2 (`weft build-agents --upload`).
The upload checks the versioned agent key first and skips an existing object;
otherwise it prepares and publishes the exact agent with a load-scaled deadline
and progress messages. That deadline also cancels cold local, SSH, and Fly
builder subprocesses and cache-lock waits. Missing R2 configuration skips the
upload. A failed
upload warns that rentals will upload lazily and does not fail the install;
launches can then retry the ordinary R2 publication when needed. The recipe
waits for prewarm before completing. Plain `go build` does not rebuild embedded
agent binaries. Deployment can prepare a missing or outdated agent on demand;
success depends on a usable source checkout, bundled agent, or configured builder.

If no cached binary exists for a host's platform, deployment falls back to a
native build on the host itself (`BuildOnHostWithProgress`). A source checkout
can also prepare its own host-native agent target on demand; the build uses the
source-hash identity in the executable and publishes it into the locked local
build cache atomically. Other unprepared cross targets still need an explicitly
configured builder (or bundled binary).

Configured Linux SSH builders require Go and GNU coreutils (`timeout` and
`nice`). Compilation uses one Go worker at reduced CPU priority, with a
ten-minute wall limit and forced process-group cleanup after a further
thirty seconds. Check available memory and disk before using a shared
builder; the configured builder order and fallback chain remain in effect.

The R2 inventory queue bridge runs state publication and inbox consumption as
independent periodic workers. Each worker is single-flight: inbox requests
retain list order and ack/idempotency semantics, but a slow request or large
backlog cannot postpone the next state heartbeat. Either worker continues when
the other fails. Shutdown stops both workers after any in-flight operation
returns; there is no goroutine per request.

The checkout binary follows the current source tree. The installed CLI prefers
its valid recorded prepared-target identity, but can fall back to a discoverable
checkout, including its compile-time source directory. Switching executables or
falling back after agent source changes can redeploy and restart a runner.

### Local agent build cache

Extraction, on-demand builds and bundle imports for one version and target
share one writer at a time. Ownership is a kernel advisory lock on the
persistent `weft-agent.lock` beside the cache entry. Waiters give up with an
error after ten minutes; they never take over based on PID, age, or unreadable
lock contents. Lock files are never deleted.

Each owner extracts or downloads into its own `.weft-agent-stage-*` directory
beside the entry. It checks that the result is a complete executable for the
agent package and requested target, then renames it into place. A failed owner
removes only its own staging directory. A crash can leave an orphaned builder
writing there; retirement requires evidence that the owner and its builder
descendants have finished. Local locks do not reconcile remote builders or Fly
machines whose controlling process died.

Production copy, upload and export consumers hold a shared read lock until
they finish with the binary. A persistent `weft-agent.use.lock` protects the
handoff from preparation to that reader lease, including lock conversion.
Bundle imports participate in the same handoff protocol.

`weft prune` previews obsolete executable-cache entries; `--apply` removes
eligible bodies in `builds-v3/`. Required target identities and executable-bound
identities for current, rollback and in-use releases remain protected. Release
evidence comes from `agent-host-sync releases gc --tool weft --dry-run --json`;
an incomplete process/file census or unavailable identity preserves the cache.
Collection also requires both locks to be freely acquired and the entry's
inode, size and modification time to remain unchanged. Lock sidecars and
unrecognized entries remain. Byte totals are logical sizes.

`builds-v3/` isolates this reader-lifetime protocol from `builds-v2/` writer
locks and `builds/` PID locks. Collection does not inspect or delete those
incompatible generations. Retiring them requires separate evidence that all
their readers, owners and builder descendants have finished; age alone is
insufficient. The first preparation of a version and target in `builds-v3/`
extracts a matching bundled binary or builds on demand. The install recipe
uses the new CLI to prepare both targets before recording their installed
identity; `just install` performs that preparation.

### Signing the macOS agent

The Go linker gives a darwin agent an ad-hoc signature with the identifier `a.out`. macOS keys App Data (TCC) permission prompts on that identity, so a host account that is asked to allow a new ad-hoc binary is asked again after every reinstall, and the dialog cannot remember the answer. Signing the agent with a stable identity and identifier makes one grant last across builds.

Signing is optional and off by default. Setting an identity in `~/.config/weft/config.toml` turns it on and makes it required:

```toml
[agent_build.codesign]
identity = "Developer ID Application: Example (TEAMID1234)"  # name or SHA-1 from `security find-identity -v -p codesigning`
identifier = "com.example.weft-agent"                         # optional; default "weft-agent"
```

When the setting is present, a deployment of a darwin agent signs a temporary copy of the cached binary on this machine just before it is copied to the host; the cache keeps the compiled bytes. Deployment fails with an error that names `[agent_build.codesign]` when:

- the keychain holds no valid code-signing identity matching `identity`;
- `codesign` fails or the signed copy does not verify;
- the configuration file cannot be read, since an unreadable setting must not turn into an unsigned install; or
- no cached darwin binary is available, so the only way to get one onto the host is to compile it there. The certificate lives on this machine, so a binary built on the host cannot carry the signature. Run `weft build-agents --targets darwin-arm64` here first, or remove the setting.

Without the setting nothing changes: no signing tool is run, no certificate is needed, and Linux targets are never signed. The agent version is a hash of source, so signing does not change which hosts report `current` in `weft host agent-status`, and a host whose agent is already current is not redeployed just to add a signature. The signature is applied the next time the agent version changes and `weft queue update <host>` installs it. The first run under a new identity may prompt once on the host.

### Artifact-only native bootstrap

A source-aware producer can export one prepared agent target bound to a
specific CLI artifact:

```bash
/path/to/weft build-agents --from-source --targets linux-amd64 \
  --bundle-cli /artifacts/weft-linux-amd64 --export-bundle /artifacts/linux-bundle
```

Run the producer from the matching reviewed source checkout. The command
prepares the requested target through the normal build path, then exports
`manifest.json` and `weft-agent` into a new directory. `--bundle-cli` defaults
to the producer's executable; specify it when exporting for another platform.
The producer checks both artifacts' Go package and target metadata without
executing a foreign binary. The agent's runtime version retains the producer's
source identity; a cross-platform bundle does not recompute that label from
the consumer's platform.

Transfer the CLI and bundle through an authenticated, full-SHA-verified
artifact channel. The manifest is trusted producer metadata, not a signature
or an independent attestation of source provenance. Schema 1 contains
`schema_version`, `agent_version`, `goos`, `goarch`, `cli_sha256`, and
`agent_sha256`; payload paths are fixed, not supplied by the manifest.

The native consumer needs neither Go nor a Weft checkout:

```bash
/immutable/release/weft build-agents --import-bundle /artifacts/linux-bundle
# After the installer's activation, record the effective CLI's own binding:
weft build-agents --import-bundle /artifacts/linux-bundle --record-installed-identity
```

Import verifies the running CLI's full SHA, native platform, agent's Go
package/target metadata and full SHA, and its actual `--version` output.
The supplied agent runs privately with bounded time and output before atomic
publication into the versioned cache. Invalid input leaves an existing cache
entry intact. Import never invokes a build, source resolution, or a remote
builder, including on an empty cache.
CLI references may use activation symlinks; verification resolves their target.
The bundled agent must be a regular executable file.

Cache-only import writes no installed identity. `--record-installed-identity`
has the consuming CLI write a fresh executable-bound schema-3 sidecar,
recording only its verified native target. Do not copy a sidecar from another
executable. Additional targets require separate source-aware preparation.
Import cannot be combined with `--from-source`, `--export-bundle`,
`--bundle-cli`, or explicit `--targets`.
Bundle path flags reject empty values before any source lookup or build.


If you suspect prewarm/build issues:

```bash
tail -n 100 ~/.cache/weft/agent-prewarm.log
```
