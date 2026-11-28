package needsizing

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2resolve"
)

// Cache successful R2 listings by database, need, and producer run. A new
// producer run naturally gets a new key; failures remain unknown and retryable.
var sizeCache = struct {
	sync.RWMutex
	values map[sizeKey]int64
}{values: make(map[sizeKey]int64)}

type sizeKey struct {
	database *sql.DB
	runID    int64
	spec     string
}

// PublishedNeedBytes returns the size of one ready artifact need. Unavailable
// evidence is an error, never a measured zero.
func PublishedNeedBytes(ctx context.Context, localDB *sql.DB, r2Client *r2.Client, spec string) (int64, error) {
	if localDB == nil {
		return 0, fmt.Errorf("need size unavailable without the database")
	}
	parsed, err := artifactspec.ParseNeedsSpec(spec)
	if err != nil {
		return 0, err
	}
	if parsed.IsAsset() {
		return 0, fmt.Errorf("asset need is not sized by the producer-publication component")
	}
	producer, err := db.ResolveArtifactProducer(ctx, localDB, parsed.Path, parsed.Version)
	if err != nil {
		return 0, err
	}
	if producer == nil || producer.LatestRunID == nil || *producer.LatestRunID <= 0 {
		return 0, fmt.Errorf("no producer attempt is available to establish the need's size")
	}
	key := sizeKey{database: localDB, runID: *producer.LatestRunID, spec: spec}
	sizeCache.RLock()
	cached, ok := sizeCache.values[key]
	sizeCache.RUnlock()
	if ok {
		return cached, nil
	}
	size, err := publishedRunNeedBytes(ctx, localDB, r2Client, parsed.Path, producer.ID, *producer.LatestRunID)
	if err != nil {
		return 0, err
	}
	sizeCache.Lock()
	sizeCache.values[key] = size
	sizeCache.Unlock()
	return size, nil
}

func publishedRunNeedBytes(ctx context.Context, localDB *sql.DB, r2Client *r2.Client, path string, producerID, runID int64) (int64, error) {
	if localDB == nil || r2Client == nil || !r2Client.IsConfigured() {
		return 0, fmt.Errorf("need size unavailable without the database and configured R2 client")
	}
	state, err := db.GetAttemptPublicationState(localDB, runID)
	if err != nil {
		return 0, err
	}
	if state == nil || state.JobID != producerID {
		return 0, fmt.Errorf("producer publication evidence is unavailable or has conflicting job attribution")
	}
	artifact, err := r2resolve.PublicationArtifact(state, path)
	if err != nil {
		return 0, err
	}
	if artifact == nil || artifact.State != db.PublicationStateReady || artifact.PayloadKey == "" {
		return 0, fmt.Errorf("producer has no ready published payload for this need")
	}
	objectKey := strings.TrimSuffix(artifact.PayloadKey, "/")
	listCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	objects, err := r2Client.ListObjects(listCtx, objectKey)
	if err != nil {
		return 0, err
	}
	var total int64
	found := false
	for _, object := range objects {
		if object.Key == objectKey || strings.HasPrefix(object.Key, objectKey+"/") {
			total += object.SizeBytes
			found = true
		}
	}
	if !found {
		return 0, fmt.Errorf("R2 listing contains no objects for the published payload; its required size is unknown")
	}
	return total, nil
}

// Estimate sums observed sizes and returns a reason when any need is unknown.
func Estimate(ctx context.Context, localDB *sql.DB, r2Client *r2.Client, needs []string) (int64, string) {
	var total int64
	var omissions []string
	for _, spec := range needs {
		if err := ctx.Err(); err != nil {
			omissions = append(omissions, "canceled while listing published need sizes")
			break
		}
		size, err := PublishedNeedBytes(ctx, localDB, r2Client, spec)
		if err != nil {
			omissions = append(omissions, fmt.Sprintf("%s: %v", spec, err))
			continue
		}
		total += size
	}
	return total, strings.Join(omissions, "; ")
}
