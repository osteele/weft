package db

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"syscall"
)

// snapshotHeadroomEstimateMultiplier adds substantial room over the current
// database footprint. It is a heuristic, not a prediction of VACUUM's output.
const snapshotHeadroomEstimateMultiplier int64 = 2

type snapshotHeadroomObservation struct {
	filesystemPath string
	availableBytes int64
	err            error
}

// snapshotHeadroomProbe is replaceable by isolated package tests. Production
// observes the filesystem containing the destination without creating files.
var snapshotHeadroomProbe = observeSnapshotHeadroom

func observeSnapshotHeadroom(destination string) snapshotHeadroomObservation {
	filesystemPath, err := nearestExistingDirectory(filepath.Dir(destination))
	if err != nil {
		return snapshotHeadroomObservation{filesystemPath: filepath.Dir(destination), err: err}
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(filesystemPath, &stat); err != nil {
		return snapshotHeadroomObservation{filesystemPath: filesystemPath, err: err}
	}
	available, err := capacityBytes(uint64(stat.Bavail), int64(stat.Bsize))
	if err != nil {
		return snapshotHeadroomObservation{filesystemPath: filesystemPath, err: err}
	}
	return snapshotHeadroomObservation{filesystemPath: filesystemPath, availableBytes: available}
}

func capacityBytes(blocks uint64, blockBytes int64) (int64, error) {
	if blockBytes <= 0 || blocks > uint64(math.MaxInt64/blockBytes) {
		return 0, fmt.Errorf("available capacity overflows int64 or has invalid block size %d", blockBytes)
	}
	return int64(blocks) * blockBytes, nil
}

// nearestExistingDirectory walks only upward from the destination's parent;
// probing never creates the snapshot directory or any other entry.
func nearestExistingDirectory(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return path, err
	}
	for {
		info, statErr := os.Stat(path)
		if statErr == nil {
			if !info.IsDir() {
				return "", fmt.Errorf("%s is not a directory", path)
			}
			return path, nil
		}
		if !os.IsNotExist(statErr) {
			return path, statErr
		}
		parent := filepath.Dir(path)
		if parent == path {
			return path, statErr
		}
		path = parent
	}
}

// conservativeSnapshotEstimate uses twice the source database and any SQLite
// companion footprint, with saturating arithmetic. VACUUM INTO may produce a
// different size; this value is intentionally an estimate, never an exact-byte
// claim.
func conservativeSnapshotEstimate(source string) (int64, error) {
	info, err := os.Stat(source)
	if err != nil {
		return 0, fmt.Errorf("inspect source database size: %w", err)
	}
	total := info.Size()
	for _, path := range companionPaths(source) {
		info, err := os.Stat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return 0, err
		}
		if info.Size() > math.MaxInt64-total {
			return math.MaxInt64, nil
		}
		total += info.Size()
	}
	return snapshotEstimateBytes(total), nil
}

func snapshotEstimateBytes(total int64) int64 {
	if total > math.MaxInt64/snapshotHeadroomEstimateMultiplier {
		return math.MaxInt64
	}
	return total * snapshotHeadroomEstimateMultiplier
}

func observeAutomaticSnapshotHeadroom(source, destination string) {
	estimate, estimateErr := conservativeSnapshotEstimate(source)
	observation := snapshotHeadroomProbe(destination)
	attrs := []any{
		"destination_path", destination,
		"filesystem_path", observation.filesystemPath,
		"estimate_basis", "2x current database plus SQLite companion file sizes; heuristic, not VACUUM output",
	}
	if estimateErr != nil {
		attrs = append(attrs, "estimate_error", estimateErr.Error())
	} else {
		attrs = append(attrs, "estimated_snapshot_bytes", estimate)
	}
	if observation.err != nil {
		attrs = append(attrs, "measurement_status", "unknown", "measurement_error", observation.err.Error())
		slog.Warn("automatic migration snapshot disk headroom unknown", attrs...)
		return
	}
	attrs = append(attrs, "available_bytes", observation.availableBytes)
	if estimateErr == nil && observation.availableBytes < estimate {
		attrs = append(attrs, "measurement_status", "low")
		slog.Warn("automatic migration snapshot disk headroom is low", attrs...)
		return
	}
	if estimateErr != nil {
		attrs = append(attrs, "measurement_status", "unknown")
		slog.Warn("automatic migration snapshot disk headroom unknown", attrs...)
	}
}
