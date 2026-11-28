package artifacts

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/r2"
)

var payloadNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// ValidatePayloadName requires one portable, non-special path component.
func ValidatePayloadName(name string) error {
	if len(name) > 128 || !payloadNamePattern.MatchString(name) || name == "." || name == ".." {
		return fmt.Errorf("payload name %q must start with a letter or digit and contain only letters, digits, '.', '_', or '-'", name)
	}
	return nil
}

// Payload staging layout, relative to LocalArtifactsDir:
//
//	payloads/<sha256>               legacy content-addressed captures (read-only now)
//	payloads/.capture-*             legacy interrupted capture temporaries
//	payloads/staging/p-<id>         one operation's transient body
//	payloads/staging/p-<id>.lease   that body's ownership lease
//	payloads/staging/.capture-*     unleased stages left by an earlier client
//	payloads/.sweep.lock            serializes collectors that remove bytes
//	payloads/.sweep-cursor          bounded-sweep progress across invocations
//
// Payload bytes here are transient upload/download staging, never a cache:
// submission publishes them to R2 before the job is accepted, and retrieval
// stages only for the duration of one verified transfer.
const (
	payloadsDirName        = "payloads"
	payloadStagingDirName  = "staging"
	payloadLeaseSuffix     = ".lease"
	payloadStagePrefix     = "p-"
	payloadLegacyTmpPrefix = ".capture-"
	payloadSweepLockName   = ".sweep.lock"
	payloadSweepCursorName = ".sweep-cursor"
	payloadLeaseMaxBytes   = 4096
)

// PayloadStageKind records why a stage exists, so a collector that finds it
// abandoned knows what it may conclude without consulting anything else.
type PayloadStageKind string

const (
	// PayloadStageCapture is submission staging. Its body is released before
	// the job is accepted (after R2 publication is verified) or on failure,
	// so an abandoned capture stage is never an accepted packet's sole copy.
	PayloadStageCapture PayloadStageKind = "capture"
	// PayloadStageDownload is one retrieval's verification stage.
	PayloadStageDownload PayloadStageKind = "download"
)

// payloadStagePhase values recorded in the lease.
const (
	payloadPhaseCreated   = "created"
	payloadPhaseCaptured  = "captured"
	payloadPhasePublished = "published"
)

type payloadStageLease struct {
	Version     int              `json:"version"`
	Kind        PayloadStageKind `json:"kind"`
	Phase       string           `json:"phase"`
	PID         int              `json:"pid"`
	Host        string           `json:"host,omitempty"`
	CreatedUnix int64            `json:"created_unix"`
	SHA256      string           `json:"sha256,omitempty"`
	SizeBytes   int64            `json:"size_bytes"`
}

// PayloadIdentity is the content identity used to verify a body anywhere.
// MD5 is optional; when known it lets a single-part R2 ETag confirm identity
// without reading the remote object.
type PayloadIdentity struct {
	Size   int64
	SHA256 string
	MD5    string
}

// PayloadStage is one operation's exclusively owned staging body. The owner
// holds an exclusive flock on the stage's lease file for the stage's whole
// life; the kernel drops it when the process exits, which is what lets a
// later nonblocking collector prove a crashed owner is gone. Release removes
// both files; nothing else ever removes a stage whose lease is held.
type PayloadStage struct {
	ID         string
	Path       string // absolute body path
	StoredPath string // data-root-relative locator recorded in job_payloads
	Kind       PayloadStageKind
	Size       int64
	SHA256     string
	MD5        string

	mu        sync.Mutex
	leasePath string
	lease     *os.File
	meta      payloadStageLease
	done      bool
}

// Identity returns the captured content identity.
func (s *PayloadStage) Identity() PayloadIdentity {
	return PayloadIdentity{Size: s.Size, SHA256: s.SHA256, MD5: s.MD5}
}

func payloadDirs() (payloadRoot, stagingDir string, err error) {
	root, err := LocalArtifactsDir()
	if err != nil {
		return "", "", err
	}
	payloadRoot = filepath.Join(root, payloadsDirName)
	return payloadRoot, filepath.Join(payloadRoot, payloadStagingDirName), nil
}

func newPayloadStageID() (string, error) {
	var buf [12]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return payloadStagePrefix + hex.EncodeToString(buf[:]), nil
}

// BeginPayloadStage creates an owned stage and returns its body open for
// writing. The caller closes the body file and must call Release (or
// Handoff) on every path.
func BeginPayloadStage(kind PayloadStageKind) (*PayloadStage, *os.File, error) {
	return beginPayloadStage(kind, "")
}

func beginPayloadStage(kind PayloadStageKind, id string) (*PayloadStage, *os.File, error) {
	switch kind {
	case PayloadStageCapture, PayloadStageDownload:
	default:
		return nil, nil, fmt.Errorf("unknown payload stage kind %q", kind)
	}
	_, stagingDir, err := payloadDirs()
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		return nil, nil, err
	}
	var lease *os.File
	for attempt := 0; lease == nil; attempt++ {
		candidate := id
		if candidate == "" {
			if candidate, err = newPayloadStageID(); err != nil {
				return nil, nil, err
			}
		}
		file, openErr := os.OpenFile(filepath.Join(stagingDir, candidate+payloadLeaseSuffix), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if openErr != nil {
			if errors.Is(openErr, os.ErrExist) && id == "" && attempt < 8 {
				continue
			}
			return nil, nil, fmt.Errorf("create payload stage lease: %w", openErr)
		}
		lease, id = file, candidate
	}
	stage := &PayloadStage{
		ID:         id,
		Path:       filepath.Join(stagingDir, id),
		StoredPath: filepath.Join(payloadsDirName, payloadStagingDirName, id),
		Kind:       kind,
		leasePath:  lease.Name(),
		lease:      lease,
	}
	// A brand-new lease is unlocked for a moment between creation and this
	// flock; collectors never act on a lease younger than the stage grace.
	// Blocking: a collector that probed the new lease in that moment holds
	// it only while it observes the grace and lets go.
	if err := syscall.Flock(int(lease.Fd()), syscall.LOCK_EX); err != nil {
		_ = os.Remove(stage.leasePath)
		_ = lease.Close()
		return nil, nil, fmt.Errorf("lock payload stage lease: %w", err)
	}
	host, _ := os.Hostname()
	stage.meta = payloadStageLease{
		Version: 1, Kind: kind, Phase: payloadPhaseCreated,
		PID: os.Getpid(), Host: host, CreatedUnix: time.Now().Unix(),
	}
	if err := stage.writeLease(true); err != nil {
		stage.discardLocked()
		return nil, nil, err
	}
	body, err := os.OpenFile(stage.Path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		stage.discardLocked()
		return nil, nil, fmt.Errorf("create payload stage body: %w", err)
	}
	return stage, body, nil
}

func (s *PayloadStage) writeLease(durable bool) error {
	data, err := json.Marshal(s.meta)
	if err != nil {
		return err
	}
	if err := s.lease.Truncate(0); err != nil {
		return fmt.Errorf("write payload stage lease: %w", err)
	}
	if _, err := s.lease.WriteAt(data, 0); err != nil {
		return fmt.Errorf("write payload stage lease: %w", err)
	}
	if durable {
		if err := s.lease.Sync(); err != nil {
			return fmt.Errorf("sync payload stage lease: %w", err)
		}
	}
	return nil
}

// discardLocked abandons a stage whose body was never created by this
// operation: only the lease (which O_EXCL proved is ours) is removed, never
// a same-named body that might belong to something else.
func (s *PayloadStage) discardLocked() {
	s.done = true
	_ = os.Remove(s.leasePath)
	s.unlock()
}

func (s *PayloadStage) unlock() {
	if s.lease == nil {
		return
	}
	_ = syscall.Flock(int(s.lease.Fd()), syscall.LOCK_UN)
	_ = s.lease.Close()
	s.lease = nil
}

// MarkPublished records that the remote store holds verified bytes for this
// stage. A collector that later finds the stage abandoned reports it as
// remote-backed; the mark never delays removal.
func (s *PayloadStage) MarkPublished() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.lease == nil {
		return nil
	}
	s.meta.Phase = payloadPhasePublished
	return s.writeLease(false)
}

// Release removes this operation's body and lease, then drops ownership. It
// is idempotent. When the body cannot be removed the lease file is kept, so
// the leftover remains a recognizable stage that the next collection pass
// reaps once the (now released) lease is free.
func (s *PayloadStage) Release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	s.done = true
	var err error
	if removeErr := os.Remove(s.Path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		err = fmt.Errorf("remove payload stage %s: %w", s.StoredPath, removeErr)
	} else if removeErr := os.Remove(s.leasePath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		err = fmt.Errorf("remove payload stage lease %s: %w", s.StoredPath, removeErr)
	}
	s.unlock()
	return err
}

// CapturePayloadStage copies a regular file into an owned capture stage
// while hashing it (SHA-256 for identity, MD5 for cheap ETag comparison).
// The source is only read; nothing outside the stage is ever removed.
func CapturePayloadStage(sourcePath string) (*PayloadStage, error) {
	source, err := os.Open(sourcePath)
	if err != nil {
		return nil, err
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file")
	}
	stage, body, err := beginPayloadStage(PayloadStageCapture, "")
	if err != nil {
		return nil, err
	}
	shaHash, md5Hash := sha256.New(), md5.New()
	size, copyErr := io.Copy(io.MultiWriter(body, shaHash, md5Hash), source)
	syncErr := error(nil)
	if copyErr == nil {
		syncErr = body.Sync()
	}
	closeErr := body.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		_ = stage.Release()
		return nil, err
	}
	stage.Size = size
	stage.SHA256 = hex.EncodeToString(shaHash.Sum(nil))
	stage.MD5 = hex.EncodeToString(md5Hash.Sum(nil))
	stage.meta.Phase = payloadPhaseCaptured
	stage.meta.SHA256 = stage.SHA256
	stage.meta.SizeBytes = size
	if err := stage.writeLease(false); err != nil {
		_ = stage.Release()
		return nil, err
	}
	return stage, nil
}

// PayloadStagingDir is the owner-private directory exposed as
// WEFT_PAYLOAD_DIR for a logical job.
func PayloadStagingDir(jobID int64) string {
	return filepath.Join("~/.cache/weft/payloads", fmt.Sprintf("%d", jobID))
}

// payloadLocalPath resolves a job payload locator to a path inside the data
// root's payloads/ namespace. Any other spelling is refused so a corrupted
// row can never turn retrieval into an arbitrary file read.
func payloadLocalPath(storedPath string) (string, error) {
	clean, err := cleanStoredPath(storedPath)
	if err != nil {
		return "", err
	}
	first, rest, ok := strings.Cut(filepath.ToSlash(clean), "/")
	if first != payloadsDirName || !ok || rest == "" {
		return "", fmt.Errorf("stored payload path %q is outside the payload namespace", storedPath)
	}
	return LocalPathFromStored(clean)
}

// OpenVerifiedPayloadBody opens a job payload's local body when, and only
// when, it is a regular file with exactly the recorded size and SHA-256. The
// returned file is positioned at its start; reading through the open
// descriptor stays correct even if a collector unlinks the path meanwhile.
// When no verified body is available, state says why (absent, failed
// verification, unreadable) and the file is nil; a local body is never
// required, because the recorded R2 object is the packet's durable custody.
func OpenVerifiedPayloadBody(storedPath string, size int64, digest string) (*os.File, string) {
	path, err := payloadLocalPath(storedPath)
	if err != nil {
		return nil, "no local locator"
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "no local copy"
	}
	if err != nil {
		return nil, fmt.Sprintf("local copy unreadable: %v", err)
	}
	if !info.Mode().IsRegular() {
		return nil, "local copy is not a regular file"
	}
	if info.Size() != size {
		return nil, "local copy failed size verification"
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Sprintf("local copy unreadable: %v", err)
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, "local copy changed while opening"
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(file, size+1))
	if err != nil {
		_ = file.Close()
		return nil, fmt.Sprintf("local copy unreadable: %v", err)
	}
	if n != size || hex.EncodeToString(hash.Sum(nil)) != digest {
		_ = file.Close()
		return nil, "local copy failed SHA-256 verification"
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, fmt.Sprintf("local copy unreadable: %v", err)
	}
	return file, "verified"
}

// PayloadRemote is the subset of the R2 client that proves a remote payload
// object's identity. *r2.Client implements it.
type PayloadRemote interface {
	HeadObject(ctx context.Context, key string) (*r2.ObjectInfo, error)
	GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error)
}

// RemotePayloadState is the outcome of VerifyRemotePayload.
type RemotePayloadState string

const (
	RemotePayloadVerified RemotePayloadState = "verified"
	RemotePayloadAbsent   RemotePayloadState = "absent"
	RemotePayloadMismatch RemotePayloadState = "mismatch"
	RemotePayloadUnknown  RemotePayloadState = "unknown"
)

// ErrPayloadReadBudget reports that verification would read more bytes than
// the caller's bound allows; the state is unknown, not mismatched.
var ErrPayloadReadBudget = errors.New("payload verification read budget exhausted")

// VerifyRemotePayload proves whether key holds exactly the bytes of want.
// Existence alone is never treated as identity: the HEAD size must match,
// and then either the single-part ETag equals want.MD5 or a streamed SHA-256
// of the object equals want.SHA256. Nothing is written locally. maxRead
// bounds streamed bytes (0 = unbounded). The error is non-nil only for
// RemotePayloadUnknown.
func VerifyRemotePayload(ctx context.Context, remote PayloadRemote, key string, want PayloadIdentity, maxRead int64) (RemotePayloadState, int64, error) {
	if remote == nil {
		return RemotePayloadUnknown, 0, errors.New("remote store not configured")
	}
	info, err := remote.HeadObject(ctx, key)
	if err != nil {
		if r2.IsNotFound(err) {
			return RemotePayloadAbsent, 0, nil
		}
		return RemotePayloadUnknown, 0, err
	}
	if info == nil {
		return RemotePayloadUnknown, 0, fmt.Errorf("head object %s: empty response", key)
	}
	if info.SizeBytes != want.Size {
		return RemotePayloadMismatch, 0, nil
	}
	etag := strings.ToLower(strings.Trim(strings.TrimSpace(info.ETag), `"`))
	if want.MD5 != "" && isMD5Hex(etag) && etag == strings.ToLower(want.MD5) {
		return RemotePayloadVerified, 0, nil
	}
	// Multipart ETags are not content digests, and a differing single-part
	// ETag can come from server-side encryption; only the bytes decide.
	if maxRead > 0 && want.Size > maxRead {
		return RemotePayloadUnknown, 0, ErrPayloadReadBudget
	}
	body, err := remote.GetObjectReader(ctx, key)
	if err != nil {
		if r2.IsNotFound(err) {
			return RemotePayloadAbsent, 0, nil
		}
		return RemotePayloadUnknown, 0, err
	}
	defer body.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(body, want.Size+1))
	if err != nil {
		return RemotePayloadUnknown, n, fmt.Errorf("read object %s: %w", key, err)
	}
	if n != want.Size || hex.EncodeToString(hash.Sum(nil)) != want.SHA256 {
		return RemotePayloadMismatch, n, nil
	}
	return RemotePayloadVerified, n, nil
}

func isMD5Hex(s string) bool {
	if len(s) != 32 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
