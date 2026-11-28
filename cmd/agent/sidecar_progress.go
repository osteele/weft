package main

import (
	"os"
	"path/filepath"
	"time"

	"github.com/osteele/weft/internal/runner"
)

// sidecarProgress retains the last known size of each tree. An unavailable
// directory must not look like a deletion (or a later recovery like growth).
// The HF probe itself resolves all HF cache roots in the download environment.
type sidecarProgress struct {
	hfBytes func() int64
	dirs    [3]string // uv cache, setup prewarm logs, agent logs
	bytes   [3]int64
	lastSum int64
	seen    bool
	at      time.Time
}

// newSidecarProgress starts the progress clock at start, the moment
// measurement begins: before the first observed change there is no evidence of
// a stall either, so a restarted sidecar must not report "no progress since
// .started" (a zero value) while a healthy download runs.
func newSidecarProgress(phaseFile string, start time.Time) *sidecarProgress {
	return &sidecarProgress{
		at:      start,
		hfBytes: func() int64 { return runner.HFDownloadProgressBytes(nil) },
		dirs: [3]string{
			runner.UVCacheProbeDir(),
			filepath.Join(os.TempDir(), setupPrewarmLogDir),
			filepath.Dir(phaseFile),
		},
	}
}

// observe records a change in the sum after the first sample. Missing or
// unreadable trees retain their last known size, never manufacturing progress.
func (p *sidecarProgress) observe(now time.Time) time.Time {
	if p == nil {
		return time.Time{}
	}
	total := p.hfBytes()
	for i, dir := range p.dirs {
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			p.bytes[i] = runner.DirSizeBytes(dir) - agentBookkeepingBytes(dir)
		}
		total += p.bytes[i]
	}
	if p.seen && total != p.lastSum {
		p.at = now
	}
	p.seen = true
	p.lastSum = total
	return p.at
}

// agentBookkeepingBytes is the size of files in dir that the agent writes
// whether or not job work advances. The operations log records background
// events such as failed heartbeat uploads: on wi8040 (wb186) it gained an
// entry every few minutes while the job loop was wedged, which counted as
// progress would have kept the stall rule from ever firing.
func agentBookkeepingBytes(dir string) int64 {
	if info, err := os.Stat(filepath.Join(dir, agentOpslogFile)); err == nil && info.Mode().IsRegular() {
		return info.Size()
	}
	return 0
}
