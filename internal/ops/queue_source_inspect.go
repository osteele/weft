package ops

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/ssh"
)

// InspectQueuedSource observes the stored receiver descriptor. It does not sync,
// stage inputs, run a command, or establish that an absent descriptor cannot arrive.
func InspectQueuedSource(host string, jobID int64, timeout time.Duration) (*opsqueue.QueuedSourceObservation, error) {
	transport, err := queueTransportForHost(host)
	if err != nil {
		return nil, err
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return nil, err
	}
	return inspectQueuedSource(host, transport, jobID, state, timeout)
}

func inspectQueuedSource(host, transport string, jobID int64, state *opsqueue.RunnerState, timeout time.Duration) (*opsqueue.QueuedSourceObservation, error) {
	if state.QueueProtocolVersion < opsqueue.QueueProtocolVersionQueuedAdoption {
		return nil, fmt.Errorf("host %s queue protocol %d cannot attest queued source adoption; update its agent first", host, state.QueueProtocolVersion)
	}
	var view opsqueue.QueuedSourceObservation
	if transport == queueTransportR2Pull {
		view = opsqueue.QueuedSourceObservation{
			APIVersion:           opsqueue.QueuedSourceObservationVersion,
			JobID:                jobID,
			ObservedAt:           state.UpdatedAt,
			StateUpdatedAt:       state.UpdatedAt,
			AgentVersion:         state.AgentVersion,
			QueueProtocolVersion: state.QueueProtocolVersion,
			Payload:              opsqueue.RunnerPayloadState{Observation: opsqueue.ObservationUnknown, Detail: "no exact receiver descriptor observed; absence is not established"},
		}
		if payload, ok := state.PendingPayloads[strconv.FormatInt(jobID, 10)]; ok {
			view.Payload = payload
		}
	} else {
		command := fmt.Sprintf("~/.cache/weft/bin/weft-agent queue-source-inspect %d", jobID)
		stdout, stderr, err := ssh.RunWithTimeout(host, command, timeout)
		if err != nil {
			if ssh.IsConnectionError(stderr) || ssh.IsConnectionError(err.Error()) {
				return nil, fmt.Errorf("%w: %s", errQueueConnection, strings.TrimSpace(stderr))
			}
			return nil, fmt.Errorf("inspect queued source on %s: %w: %s", host, err, strings.TrimSpace(stderr))
		}
		if err := json.Unmarshal([]byte(stdout), &view); err != nil {
			return nil, fmt.Errorf("decode queued source observation on %s: %w", host, err)
		}
	}
	view.Host = host
	if view.APIVersion != opsqueue.QueuedSourceObservationVersion || view.JobID != jobID ||
		view.QueueProtocolVersion < opsqueue.QueueProtocolVersionQueuedAdoption {
		return nil, fmt.Errorf("host %s returned an incompatible queued source observation", host)
	}
	for _, observed := range [...]int64{view.ObservedAt, view.StateUpdatedAt} {
		age := time.Since(time.Unix(observed, 0))
		if observed <= 0 || age > inventoryStateMaxAge || age < -inventoryStateMaxAge {
			return nil, fmt.Errorf("host %s queued source observation is stale or unclocked", host)
		}
	}
	if view.Payload.Observation != opsqueue.ObservationPresent || view.Payload.RunID <= 0 ||
		view.Payload.SourceManifestSHA256 == "" || view.Payload.CommandSHA256 == "" {
		return &view, fmt.Errorf("host %s has no confirmed exact pinned queue descriptor: %s", host, view.Payload.Detail)
	}
	return &view, nil
}
