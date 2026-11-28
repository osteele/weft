package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"sync"
	"time"

	"github.com/osteele/weft/internal/cloudlog"
	"github.com/osteele/weft/internal/oplog"
)

const liveLogUploadInterval = 60 * time.Second

type liveLogUploadState struct {
	partHashes   map[int]uint64
	manifestJSON string
	readErr      string
}

// startLogUploader tails logPath to per-part R2 keys. ctx scopes the transfer
// lifetime: canceling it aborts any in-flight chunk PUT (the rclone child is
// killed via its command context) and shortens the final upload on stop, so a
// stalled R2 cannot pin the agent after execution has finished (wb236). The
// returned stop signals the worker, runs one final best-effort upload under
// ctx, and joins the worker.
func startLogUploader(ctx context.Context, bucket string, jobID, runID int64, logPath string) func() {
	var once sync.Once
	done := make(chan struct{})
	stopped := make(chan struct{})
	state := &liveLogUploadState{partHashes: make(map[int]uint64)}

	stop := func() {
		once.Do(func() { close(done) })
		<-stopped
	}

	fatalAgentGo("live-log-uploader", func() {
		defer close(stopped)
		ticker := time.NewTicker(liveLogUploadInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				uploadLiveLog(ctx, bucket, jobID, runID, logPath, state)
				return
			case <-ticker.C:
				uploadLiveLog(ctx, bucket, jobID, runID, logPath, state)
			}
		}
	})

	return stop
}

func uploadLiveLog(ctx context.Context, bucket string, jobID, runID int64, logPath string, state *liveLogUploadState) {
	data, err := os.ReadFile(logPath)
	if err != nil {
		// A missing file is the ordinary state before the job writes output.
		// Any other read failure is a malfunction that would otherwise leave
		// no trace, so record it — once per distinct error, since this runs
		// every tick for the life of the job.
		reason := err.Error()
		if !errors.Is(err, os.ErrNotExist) && state.readErr != reason {
			oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
				oplog.WithDetailf("live log unreadable at %s", logPath),
				oplog.WithError(err))
		}
		state.readErr = reason
		return
	}
	state.readErr = ""
	if len(data) == 0 {
		return
	}

	manifest, chunks := cloudlog.BuildRunChunks(jobID, runID, data, cloudlog.DefaultChunkTargetBytes)
	if len(chunks) == 0 {
		return
	}

	for _, chunk := range chunks {
		// A canceled transfer scope (the bounded post-execution diagnostics
		// window) ends the whole upload, not just the current chunk: a
		// per-command timeout alone is not an aggregate deadline.
		if err := ctx.Err(); err != nil {
			return
		}
		hash := hashChunk(chunk.Content)
		if state.partHashes[chunk.Part.Part] == hash {
			continue
		}
		start := time.Now()
		if err := r2PutContext(ctx, bucket, chunk.Part.Key, string(chunk.Content)); err != nil {
			oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
				oplog.WithDetailf("live log part=%d", chunk.Part.Part),
				oplog.WithError(err), oplog.WithDuration(time.Since(start)))
			return
		}
		state.partHashes[chunk.Part.Part] = hash
		oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
			oplog.WithDetailf("live log part=%d", chunk.Part.Part),
			oplog.WithDuration(time.Since(start)))
	}

	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode live log manifest for job %d: %v\n", jobID, err)
		return
	}
	if state.manifestJSON == string(manifestJSON) {
		return
	}

	start := time.Now()
	if err := r2PutContext(ctx, bucket, cloudlog.ManifestKeyForRun(jobID, runID), string(manifestJSON)); err != nil {
		oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
			oplog.WithDetail("live log manifest"),
			oplog.WithError(err), oplog.WithDuration(time.Since(start)))
		return
	}
	state.manifestJSON = string(manifestJSON)
	oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
		oplog.WithDetail("live log manifest"), oplog.WithDuration(time.Since(start)))
}

func hashChunk(content []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(content)
	return h.Sum64()
}
