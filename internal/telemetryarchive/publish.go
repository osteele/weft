package telemetryarchive

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

// ObjectStore is the subset of the R2 client used to publish and verify raw
// telemetry objects. *r2.Client implements it.
type ObjectStore interface {
	HeadObject(ctx context.Context, key string) (*r2.ObjectInfo, error)
	PutObjectConditional(ctx context.Context, key string, body io.Reader, contentType, ifMatch, ifNoneMatch string) (string, error)
	GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error)
}

// ErrPublicationUnverified marks an upload whose outcome does not prove R2
// durability: a transport error, an unexpected response, or a post-write
// observation that disagrees with the source. The source must be retained.
var ErrPublicationUnverified = errors.New("R2 publication not verified")

// ErrRemoteConflict marks an existing R2 object at the attempt's canonical
// key whose bytes differ from the verified source. It is never overwritten.
var ErrRemoteConflict = errors.New("R2 object differs from the verified source")

// ErrSourceMismatch marks a local source whose bytes no longer match the
// size and digest recorded for it.
var ErrSourceMismatch = errors.New("raw telemetry source failed verification")

// maxSingleObjectBytes is the S3 single-request upload ceiling. Conditional
// create-only writes are single requests, so larger raw streams are refused
// explicitly rather than written without the overwrite guard.
const maxSingleObjectBytes = 5 << 30

const rawTelemetryContentType = "application/x-ndjson"

// Receipt proves that exact bytes are stored in R2 at Key. A snapshot receipt
// preserves known bytes without claiming the producer stream is complete.
type Receipt struct {
	JobID     int64
	AttemptID int64
	Kind      string
	Key       string
	ETag      string
	Size      int64
	SHA256    string
}

// CanonicalKey returns the immutable, attempt-scoped R2 key for one raw
// telemetry kind. Run identity is part of the key, so a receipt cannot
// describe another attempt's stream. It is the same convention the registry
// enforces when binding receipts and pruning rows (db.RawTelemetryKey).
func CanonicalKey(kind string, jobID, runID int64) (string, error) {
	return db.RawTelemetryKey(kind, jobID, runID)
}

// Expectation optionally pins the source to a previously recorded size and
// digest. A mismatch is detected before any network write.
type Expectation struct {
	Size   int64
	SHA256 string
}

// Publish stores one attempt's raw stream at its canonical R2 key and returns
// a receipt only after R2 reports an object of the same size whose ETag (or,
// when the ETag cannot be derived from the content, a streamed digest) proves
// the same bytes. The write is create-only: an existing object is verified,
// never replaced. src is read twice (digest, then upload) and never buffered
// whole by Publish.
func Publish(ctx context.Context, store ObjectStore, jobID, runID int64, kind string, src io.ReadSeeker, expect Expectation) (Receipt, error) {
	return publish(ctx, store, jobID, runID, kind, src, expect, false)
}

// PublishSnapshot preserves known bytes at a content-addressed key without
// reserving the producer's complete-stream key or stopping backfill.
func PublishSnapshot(ctx context.Context, store ObjectStore, jobID, runID int64, kind string, src io.ReadSeeker, expect Expectation) (Receipt, error) {
	return publish(ctx, store, jobID, runID, kind, src, expect, true)
}

func publish(ctx context.Context, store ObjectStore, jobID, runID int64, kind string, src io.ReadSeeker, expect Expectation, snapshot bool) (Receipt, error) {
	if store == nil {
		return Receipt{}, fmt.Errorf("%w: no R2 client", ErrPublicationUnverified)
	}
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return Receipt{}, fmt.Errorf("rewind raw telemetry source: %w", err)
	}
	digest, err := digestContent(src)
	if err != nil {
		return Receipt{}, fmt.Errorf("digest raw telemetry source: %w", err)
	}
	if digest.size == 0 {
		return Receipt{}, fmt.Errorf("raw %s telemetry for job %d attempt %d is empty", kind, jobID, runID)
	}
	if expect.SHA256 != "" && (expect.SHA256 != digest.sha256 || expect.Size != digest.size) {
		return Receipt{}, fmt.Errorf("%w: job %d attempt %d %s has %d bytes sha256 %s, recorded %d bytes sha256 %s",
			ErrSourceMismatch, jobID, runID, kind, digest.size, digest.sha256, expect.Size, expect.SHA256)
	}
	if digest.size > maxSingleObjectBytes {
		return Receipt{}, fmt.Errorf("raw %s telemetry for job %d attempt %d is %d bytes, above the %d-byte create-only upload limit",
			kind, jobID, runID, digest.size, int64(maxSingleObjectBytes))
	}
	var key string
	if snapshot {
		key, err = db.RawTelemetrySnapshotKey(kind, jobID, runID, digest.sha256)
	} else {
		key, err = CanonicalKey(kind, jobID, runID)
	}
	if err != nil {
		return Receipt{}, err
	}
	receipt := Receipt{JobID: jobID, AttemptID: runID, Kind: kind, Key: key, Size: digest.size, SHA256: digest.sha256}

	if etag, found, err := verifyExisting(ctx, store, key, digest); err != nil {
		return Receipt{}, err
	} else if found {
		receipt.ETag = etag
		return receipt, nil
	}

	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return Receipt{}, fmt.Errorf("rewind raw telemetry source: %w", err)
	}
	putETag, err := store.PutObjectConditional(ctx, key, src, rawTelemetryContentType, "", "*")
	if err != nil {
		if r2.IsPreconditionFailed(err) {
			// Another writer created the key between the check and the
			// write. Its bytes are accepted only if they are ours.
			etag, found, verifyErr := verifyExisting(ctx, store, key, digest)
			if verifyErr != nil {
				return Receipt{}, verifyErr
			}
			if !found {
				return Receipt{}, fmt.Errorf("%w: create of %s was refused but the object is not visible", ErrPublicationUnverified, key)
			}
			receipt.ETag = etag
			return receipt, nil
		}
		return Receipt{}, fmt.Errorf("%w: put %s: %v", ErrPublicationUnverified, key, err)
	}
	if putETag != "" && normalizeETag(putETag) != digest.md5 {
		return Receipt{}, fmt.Errorf("%w: R2 acknowledged %s with ETag %s, expected %s", ErrPublicationUnverified, key, putETag, digest.md5)
	}
	info, err := store.HeadObject(ctx, key)
	if err != nil {
		return Receipt{}, fmt.Errorf("%w: confirm %s: %v", ErrPublicationUnverified, key, err)
	}
	if info.SizeBytes != digest.size || normalizeETag(info.ETag) != digest.md5 {
		return Receipt{}, fmt.Errorf("%w: R2 reports %s as %d bytes ETag %s, expected %d bytes ETag %s",
			ErrPublicationUnverified, key, info.SizeBytes, info.ETag, digest.size, digest.md5)
	}
	receipt.ETag = normalizeETag(info.ETag)
	return receipt, nil
}

// verifyExisting reports whether key already holds the source bytes. A
// missing object is (false, nil); a present object with other bytes is a
// conflict; an unknown outcome is an unverified-publication error.
func verifyExisting(ctx context.Context, store ObjectStore, key string, digest contentDigest) (string, bool, error) {
	info, err := store.HeadObject(ctx, key)
	if err != nil {
		if r2.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: inspect %s: %v", ErrPublicationUnverified, key, err)
	}
	if info.SizeBytes != digest.size {
		return "", true, fmt.Errorf("%w: %s holds %d bytes, verified source has %d", ErrRemoteConflict, key, info.SizeBytes, digest.size)
	}
	etag := normalizeETag(info.ETag)
	if etag == digest.md5 || etag == digest.multipartETag {
		return etag, true, nil
	}
	// The ETag was produced by another part layout, so only the bytes can
	// prove identity. Stream them through a digest without retaining them.
	remoteSize, remoteSHA, err := streamDigest(ctx, store, key)
	if err != nil {
		return "", true, fmt.Errorf("%w: verify existing %s: %v", ErrPublicationUnverified, key, err)
	}
	if remoteSize != digest.size || remoteSHA != digest.sha256 {
		return "", true, fmt.Errorf("%w: %s holds %d bytes sha256 %s, verified source has %d bytes sha256 %s",
			ErrRemoteConflict, key, remoteSize, remoteSHA, digest.size, digest.sha256)
	}
	return etag, true, nil
}

func streamDigest(ctx context.Context, store ObjectStore, key string) (int64, string, error) {
	body, err := store.GetObjectReader(ctx, key)
	if err != nil {
		return 0, "", err
	}
	defer body.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, body)
	if err != nil {
		return n, "", err
	}
	return n, hex.EncodeToString(hash.Sum(nil)), nil
}

func normalizeETag(etag string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(etag), `"`))
}

type contentDigest struct {
	size          int64
	sha256        string
	md5           string
	multipartETag string
}

// digestWriter computes, in one pass, the SHA-256 identity of the content and
// the ETags S3-compatible stores assign to a single-request upload (MD5) and
// to a multipart upload with this repository's default part size.
type digestWriter struct {
	sha      hash.Hash
	whole    hash.Hash
	part     hash.Hash
	partFill int64
	partSums []byte
	parts    int
	size     int64
}

func newDigestWriter() *digestWriter {
	return &digestWriter{sha: sha256.New(), whole: md5.New(), part: md5.New()}
}

func (d *digestWriter) Write(p []byte) (int, error) {
	n := len(p)
	d.sha.Write(p)
	d.whole.Write(p)
	d.size += int64(n)
	for len(p) > 0 {
		room := int64(r2.MultipartPartSizeBytes) - d.partFill
		chunk := int64(len(p))
		if chunk > room {
			chunk = room
		}
		d.part.Write(p[:chunk])
		d.partFill += chunk
		p = p[chunk:]
		if d.partFill == int64(r2.MultipartPartSizeBytes) {
			d.closePart()
		}
	}
	return n, nil
}

func (d *digestWriter) closePart() {
	d.partSums = append(d.partSums, d.part.Sum(nil)...)
	d.parts++
	d.part.Reset()
	d.partFill = 0
}

func (d *digestWriter) finish() contentDigest {
	if d.partFill > 0 {
		d.closePart()
	}
	composite := md5.Sum(d.partSums)
	return contentDigest{
		size:          d.size,
		sha256:        hex.EncodeToString(d.sha.Sum(nil)),
		md5:           hex.EncodeToString(d.whole.Sum(nil)),
		multipartETag: hex.EncodeToString(composite[:]) + "-" + strconv.Itoa(d.parts),
	}
}

func digestContent(r io.Reader) (contentDigest, error) {
	writer := newDigestWriter()
	if _, err := io.Copy(writer, r); err != nil {
		return contentDigest{}, err
	}
	return writer.finish(), nil
}
