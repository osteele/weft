# Workspace-authority fencing for submissions

Status: **Blocked on the agent-loom am102 contract; not implemented.**

Weft must not treat a local pre-submit authority check as a fence. A lease can change after the check and before hub admission. The required end-to-end contract is:

1. Before creating either a local-ledger run request or a signed edge job submission, Weft invokes `agent-loom authority check --path <working_dir> --op submit --json`. Exit 0 allows preparation; exit 3 denies it. Other failures are indeterminate and must fail closed, particularly when Weft is configured with `[edge] role = "edge"` (including when the agent-loom edge marker is absent).
2. The result must contain the checked holder host, lease id, and authority epoch. Weft includes those values in the `weft.job-submission/v1` payload; an advisory local result alone is not sufficient.
3. At hub admission, before recording/admitting the job, Weft asks the agent-loom store to validate that the lease id is still held by the claimed host at the claimed epoch. A stale, missing, or mismatched authority is a terminal refusal. Store unavailability is unknown and must not admit the request.

The required second operation (`authority check --holder-host H --epoch N`) was specified as work agent-loom will add, not as an interface available to this Weft snapshot. The intake also does not provide the am102 output schema or a stable executable invocation/result contract for carrying the lease id and epoch. Consequently this change cannot safely implement either the payload contract or hub recheck. Weft must not claim the issue is fixed by adding only a pre-submit subprocess check: that would leave the race in place and falsely suggest fencing. Implement this after the am102 command and result schema are available, with tests for deny, unavailable, lease turnover between submit and admission, and edge-role fail-closed behavior.

No fallback is permitted when the authority service is unavailable. This requirement applies to both ordinary `run` placement and edge `run`; edge role must not infer permission from the absence of an edge marker.

## Related behavior

The edge inbox admission path is `internal/edge.Admit`; job payload encoding is in `internal/edge/payload.go`; the run submit entry is `cmd/run.go`. The checked lease identity must survive all three boundaries without being regenerated or silently dropped.

## Separate artifact retrieval observation

Issue wb343 describes one local output-get process aborting with SIGABRT and no output, followed by successful public artifact retrieval of the same outputs. The single observation does not establish a Weft producer failure, data loss, or a reproducible client defect. Keep using the successful `weft artifact cat` path to recover data; preserve the exact failing command, version, and process artifacts if it recurs. Do not classify missing stdout/stderr from an aborted client as evidence that the producer omitted the artifact. There is not enough reproducible evidence in this intake to justify a retry or subprocess workaround.

This observation is independent of authority fencing and is recorded here only to make its current attribution explicit; it does not establish a root cause or close the retrieval issue.

## Validation/deployment limitation

No external agent-loom store, studio host, or R2 credentials are available in this source intake. Therefore neither authority fencing nor live edge transport provisioning can be verified here. Filesystem transport tests are not a substitute for those external checks.
