package ops

import (
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

func ResolveBackend(host string, timeout time.Duration) (string, error) {
	if backend := configuredBackend(host); backend != "" {
		return backend, nil
	}
	return probeBackend(host, timeout)
}

func configuredBackend(host string) string {
	cfg, _ := config.Load()
	return normalizeBackend(cfg.HostBackend(host))
}

func normalizeBackend(backend string) string {
	backend = strings.ToLower(strings.TrimSpace(backend))
	switch backend {
	case db.BackendQueueRunner, db.BackendSlurm, db.BackendVastai:
		return backend
	default:
		return ""
	}
}

func probeBackend(host string, timeout time.Duration) (string, error) {
	backend, err := probeBackendEvidence(host, timeout)
	if err != nil || backend != "" {
		return backend, err
	}
	// Ordinary jobs keep the historical default: a host showing neither
	// backend is treated as a queue-runner destination.
	return db.BackendQueueRunner, nil
}

// probeBackendEvidence reports the backend a host positively shows, or ""
// when it shows neither a weft-agent nor the Slurm client tools. Callers
// that must not assume native support (explicit source reuse) use this
// instead of probeBackend's queue-runner fallthrough.
func probeBackendEvidence(host string, timeout time.Duration) (string, error) {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	queueRunnerInstalled, err := hasQueueRunner(host, timeout)
	if err != nil {
		if ssh.IsConnectionError(err.Error()) {
			return "", err
		}
	}
	if queueRunnerInstalled {
		return db.BackendQueueRunner, nil
	}
	slurmAvailable, err := hasSlurm(host, timeout)
	if err != nil {
		if ssh.IsConnectionError(err.Error()) {
			return "", err
		}
	}
	if slurmAvailable {
		return db.BackendSlurm, nil
	}
	return "", nil
}

// resolveSourceReuseDestinationBackend resolves the destination backend
// for an explicit source-reuse job: the configured host backend when set,
// otherwise positive probe evidence. It never consults the queue row's
// stored or defaulted backend, and returns "" when support is unknown.
func resolveSourceReuseDestinationBackend(host string, timeout time.Duration) (string, error) {
	if backend := configuredBackend(host); backend != "" {
		return backend, nil
	}
	return probeBackendEvidence(host, timeout)
}

func hasQueueRunner(host string, timeout time.Duration) (bool, error) {
	cmd := "test -x ~/.cache/weft/bin/weft-agent"
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) {
			return false, fmt.Errorf("connection error: %s", strings.TrimSpace(stderr))
		}
		return false, nil
	}
	return true, nil
}

func hasSlurm(host string, timeout time.Duration) (bool, error) {
	cmd := "command -v sbatch >/dev/null 2>&1 && command -v squeue >/dev/null 2>&1 && command -v sacct >/dev/null 2>&1"
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) {
			return false, fmt.Errorf("connection error: %s", strings.TrimSpace(stderr))
		}
		return false, nil
	}
	return true, nil
}
