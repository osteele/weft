package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
)

const dataPublishJSONTestName = "exp540-planning-shapes"
const dataPublishJSONTestTargetPath = "output/exp540-planning-source/shapes.jsonl"

// Decode as a consumer so production field/tag changes cannot redefine expectations.
type publishedAssetReceipt struct {
	APIVersion  string `json:"api_version"`
	Name        string `json:"name"`
	AssetRef    string `json:"asset_ref"`
	R2Key       string `json:"r2_key"`
	ContentHash string `json:"sha256"`
	SizeBytes   int64  `json:"size_bytes"`
	ContentType string `json:"content_type"`
	TargetPath  string `json:"target_path"`
	Uploaded    bool   `json:"uploaded"`
}

// executeDataPublishForTest publishes src through the public Cobra entry
// point with the given extra flags, capturing stdout in the returned buffer.
func executeDataPublishForTest(t *testing.T, r2Client *fakeDataPublishR2, src string, extraFlags ...string) *bytes.Buffer {
	t.Helper()

	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousJSON := dataJSON
	var output bytes.Buffer
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		dataJSON = previousJSON
	})
	rootCmd.SetOut(&output)
	rootCmd.SetErr(io.Discard)
	args := append([]string{
		"data", "publish", src,
		"--name", dataPublishJSONTestName,
		"--target-path", dataPublishJSONTestTargetPath,
	}, extraFlags...)
	rootCmd.SetArgs(args)
	if _, err := rootCmd.ExecuteC(); err != nil {
		t.Fatalf("execute data publish %v: %v", extraFlags, err)
	}
	return &output
}

func writeDataPublishJSONSource(t *testing.T) (string, []byte) {
	t.Helper()
	src := filepath.Join(t.TempDir(), "shapes.jsonl")
	content := []byte("id,shape\n1,triangle\n2,square\n")
	if err := os.WriteFile(src, content, 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}
	return src, content
}

// Regression for wb229: `weft data publish --json` must emit exactly one
// machine-readable publication receipt through the public Cobra entry point,
// with values matching the real source content and the persisted named-asset
// registration. Restoring unconditional human output fails this test at the
// JSON decode.
func TestDataPublishJSONEmitsVersionedReceipt(t *testing.T) {
	src, content := writeDataPublishJSONSource(t)
	r2Client := &fakeDataPublishR2{objects: make(map[string][]byte)}
	setupDataPublishTest(t, r2Client)

	digest := sha256.Sum256(content)
	wantHash := hex.EncodeToString(digest[:])

	output := executeDataPublishForTest(t, r2Client, src, "--json")

	var receipt publishedAssetReceipt
	decoder := json.NewDecoder(bytes.NewReader(output.Bytes()))
	if err := decoder.Decode(&receipt); err != nil {
		t.Fatalf("decode receipt: %v; output: %q", err, output.String())
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatalf("expected exactly one JSON receipt; extra decode = %v; output: %q", err, output.String())
	}

	if receipt.APIVersion != "weft.data.publish.v1" {
		t.Errorf("api_version = %q, want weft.data.publish.v1", receipt.APIVersion)
	}
	if receipt.Name != dataPublishJSONTestName {
		t.Errorf("name = %q, want %q", receipt.Name, dataPublishJSONTestName)
	}
	if receipt.AssetRef != "asset:"+dataPublishJSONTestName {
		t.Errorf("asset_ref = %q, want asset:%s", receipt.AssetRef, dataPublishJSONTestName)
	}
	if receipt.ContentHash != wantHash {
		t.Errorf("sha256 = %q, want digest of the real source bytes %q", receipt.ContentHash, wantHash)
	}
	if receipt.SizeBytes != int64(len(content)) {
		t.Errorf("size_bytes = %d, want %d", receipt.SizeBytes, len(content))
	}
	if receipt.ContentType != string(dataloc.ContentTypeFile) {
		t.Errorf("content_type = %q, want %q", receipt.ContentType, dataloc.ContentTypeFile)
	}
	if receipt.TargetPath != dataPublishJSONTestTargetPath {
		t.Errorf("target_path = %q, want %q", receipt.TargetPath, dataPublishJSONTestTargetPath)
	}
	if receipt.R2Key != r2keys.NamedAsset(wantHash) {
		t.Errorf("r2_key = %q, want %q", receipt.R2Key, r2keys.NamedAsset(wantHash))
	}
	if !receipt.Uploaded {
		t.Error("uploaded = false for a fresh object; upload path must report truthfully")
	}

	// The receipt must match the persisted named-asset registration.
	database, err := db.Open()
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer database.Close()
	asset, err := db.GetNamedAssetByName(context.Background(), database, dataPublishJSONTestName)
	if err != nil {
		t.Fatalf("GetNamedAssetByName: %v", err)
	}
	if asset.ContentHash != receipt.ContentHash || asset.SizeBytes != receipt.SizeBytes ||
		asset.ContentType != receipt.ContentType || asset.TargetPath != receipt.TargetPath {
		t.Fatalf("persisted asset %+v does not match receipt %+v", asset, receipt)
	}

	// And the bytes staged in the store must be the real source bytes.
	if got := r2Client.objects[receipt.R2Key]; !bytes.Equal(got, content) {
		t.Fatalf("uploaded bytes = %q, want source bytes %q", got, content)
	}
}

type namedAssetReceiptOrderWriter struct {
	database                     *sql.DB
	output                       bytes.Buffer
	registrationMissingAtReceipt bool
}

func (w *namedAssetReceiptOrderWriter) Write(p []byte) (int, error) {
	if _, err := db.GetNamedAssetByName(context.Background(), w.database, dataPublishJSONTestName); err != nil {
		w.registrationMissingAtReceipt = true
	}
	return w.output.Write(p)
}

// holdSQLiteWriter opens a second real handle to the test database, as a
// concurrent weft CLI would, and takes SQLite's writer lock (BEGIN IMMEDIATE
// via the production _txlock=immediate DSN). release is idempotent and also
// runs at cleanup, before the handle is closed.
func holdSQLiteWriter(t *testing.T) (*sql.DB, func()) {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatalf("open competing database handle: %v", err)
	}
	t.Cleanup(func() { database.Close() })
	lock, err := database.Begin()
	if err != nil {
		t.Fatalf("begin competing writer: %v", err)
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			if err := lock.Rollback(); err != nil {
				t.Errorf("release competing writer: %v", err)
			}
		})
	}
	t.Cleanup(release)
	return database, release
}

// publishBusyObserver reports when the publication's own SQLite connection
// receives a real SQLITE_BUSY. busy closes after the first such result.
type publishBusyObserver struct {
	busy      chan struct{}
	busyOnce  sync.Once
	busyCount atomic.Int64
}

// observePublishSQLiteBusy points the publication's database handle at the
// test database through the real SQLite driver taken from base, wrapped only
// to observe Exec results. busy_timeout(1) makes a held writer lock surface
// promptly as SQLITE_BUSY. The driver's error is returned to the caller
// unchanged, so only the production retry can turn it into a successful
// publish. Call after setupDataPublishTest, which restores dataPublishOpenDB.
func observePublishSQLiteBusy(t *testing.T, base *sql.DB) *publishBusyObserver {
	t.Helper()
	observer := &publishBusyObserver{busy: make(chan struct{})}
	connector := &busyObservingConnector{
		inner:    base.Driver(),
		dsn:      fmt.Sprintf("file:%s?_pragma=busy_timeout(1)&_pragma=foreign_keys(ON)&_txlock=immediate", db.Path()),
		observer: observer,
	}
	dataPublishOpenDB = func() (*sql.DB, error) { return sql.OpenDB(connector), nil }
	return observer
}

type busyObservingConnector struct {
	inner    driver.Driver
	dsn      string
	observer *publishBusyObserver
}

func (c *busyObservingConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.inner.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &busyObservingConn{Conn: conn, observer: c.observer}, nil
}

func (c *busyObservingConnector) Driver() driver.Driver { return c.inner }

type busyObservingConn struct {
	driver.Conn
	observer *publishBusyObserver
}

func (c *busyObservingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		// Unobserved fallback: the test then fails for lack of a busy signal
		// rather than passing without contention.
		return nil, driver.ErrSkip
	}
	result, err := execer.ExecContext(ctx, query, args)
	if db.IsDatabaseLocked(err) {
		c.observer.busyCount.Add(1)
		c.observer.busyOnce.Do(func() { close(c.observer.busy) })
	}
	return result, err
}

// executeDataPublishWithContext runs `weft data publish --json` through the
// public Cobra entry point with ctx as the publish command's context.
func executeDataPublishWithContext(t *testing.T, ctx context.Context, out io.Writer, src string) error {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousJSON := dataJSON
	previousCtx := dataPublishCmd.Context()
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		dataJSON = previousJSON
		dataPublishCmd.SetContext(previousCtx)
	})
	// Cobra copies the root context only into a subcommand whose context is
	// unset, and an earlier execution leaves one behind. Set it on the
	// subcommand directly so the root keeps no canceled context for later tests.
	dataPublishCmd.SetContext(ctx)
	rootCmd.SetOut(out)
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs([]string{"data", "publish", src, "--name", dataPublishJSONTestName,
		"--target-path", dataPublishJSONTestTargetPath, "--json"})
	_, err := rootCmd.ExecuteC()
	return err
}

// A competing SQLite writer blocks name registration after the blob is
// uploaded. The writer is released only after the publication's own
// connection has received a real SQLITE_BUSY, so the publish can succeed only
// by retrying the metadata write. It must not re-probe or re-upload the blob,
// and must emit its receipt only after the row is queryable.
func TestDataPublishRetriesSQLiteContentionBeforeReceipt(t *testing.T) {
	src, content := writeDataPublishJSONSource(t)
	r2Client := &fakeDataPublishR2{objects: make(map[string][]byte)}
	setupDataPublishTest(t, r2Client)
	database, release := holdSQLiteWriter(t)
	observer := observePublishSQLiteBusy(t, database)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	releaserDone := make(chan struct{})
	go func() {
		defer close(releaserDone)
		select {
		case <-observer.busy:
		case <-ctx.Done():
		}
		release()
	}()
	t.Cleanup(func() {
		cancel()
		<-releaserDone
	})

	writer := &namedAssetReceiptOrderWriter{database: database}
	if err := executeDataPublishWithContext(t, ctx, writer, src); err != nil {
		t.Fatalf("execute data publish under contention: %v", err)
	}
	if observer.busyCount.Load() == 0 {
		t.Fatal("publication connection never received SQLITE_BUSY; contention was not exercised")
	}
	if writer.registrationMissingAtReceipt {
		t.Fatal("success receipt was written before named-asset registration was queryable")
	}
	if r2Client.existsCalls != 1 || r2Client.putCalls != 1 {
		t.Fatalf("R2 probes = %d, uploads = %d; want exactly one each despite %d SQLITE_BUSY result(s)",
			r2Client.existsCalls, r2Client.putCalls, observer.busyCount.Load())
	}

	digest := sha256.Sum256(content)
	wantHash := hex.EncodeToString(digest[:])
	output := writer.output.Bytes()
	var receipt publishedAssetReceipt
	if err := json.Unmarshal(output, &receipt); err != nil {
		t.Fatalf("decode receipt: %v; output: %q", err, string(output))
	}
	asset, err := db.GetNamedAssetByName(context.Background(), database, dataPublishJSONTestName)
	if err != nil {
		t.Fatalf("lookup registered asset after receipt: %v", err)
	}
	if asset.Name != dataPublishJSONTestName || asset.ContentHash != wantHash ||
		asset.SizeBytes != int64(len(content)) || asset.ContentType != string(dataloc.ContentTypeFile) ||
		asset.TargetPath != dataPublishJSONTestTargetPath {
		t.Fatalf("registered asset = %+v", asset)
	}
	if receipt.Name != asset.Name || receipt.ContentHash != asset.ContentHash || receipt.TargetPath != asset.TargetPath {
		t.Fatalf("receipt %+v does not match registered asset %+v", receipt, asset)
	}
	if got := r2Client.objects[r2keys.NamedAsset(wantHash)]; !bytes.Equal(got, content) {
		t.Fatalf("stored content = %q, want source %q", got, content)
	}
}

// Canceling the publish while a competing writer still holds SQLite's lock
// must stop the metadata retry: the command fails with the cancellation,
// emits no success receipt, and leaves the name unregistered. The uploaded
// content-addressed blob may remain, so it is not asserted either way.
func TestDataPublishCancellationStopsSQLiteContentionRetry(t *testing.T) {
	src, _ := writeDataPublishJSONSource(t)
	r2Client := &fakeDataPublishR2{objects: make(map[string][]byte)}
	setupDataPublishTest(t, r2Client)
	database, release := holdSQLiteWriter(t)
	observer := observePublishSQLiteBusy(t, database)

	deadline, stopDeadline := context.WithTimeout(context.Background(), 20*time.Second)
	ctx, cancel := context.WithCancel(deadline)
	helperDone := make(chan struct{})
	go func() {
		defer close(helperDone)
		select {
		case <-observer.busy:
			cancel()
		case <-deadline.Done():
		}
		// Keep holding the writer while the publish winds down. Releasing at
		// the deadline (or cleanup) bounds a publish that ignores cancellation.
		<-deadline.Done()
		release()
	}()
	t.Cleanup(func() {
		cancel()
		stopDeadline()
		<-helperDone
	})

	var output bytes.Buffer
	err := executeDataPublishWithContext(t, ctx, &output, src)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publish error = %v, want one wrapping %v", err, context.Canceled)
	}
	if observer.busyCount.Load() == 0 {
		t.Fatal("publication connection never received SQLITE_BUSY; cancellation did not interrupt contention")
	}
	if bytes.Contains(output.Bytes(), []byte(`"weft.data.publish.v1"`)) {
		t.Fatalf("canceled publish emitted a success receipt: %s", output.String())
	}
	if r2Client.existsCalls != 1 || r2Client.putCalls != 1 {
		t.Fatalf("R2 probes = %d, uploads = %d; want exactly one each", r2Client.existsCalls, r2Client.putCalls)
	}

	release()
	if asset, err := db.GetNamedAssetByName(context.Background(), database, dataPublishJSONTestName); !errors.Is(err, db.ErrNamedAssetNotFound) {
		t.Fatalf("after canceled publish, lookup = %+v, %v; want %v", asset, err, db.ErrNamedAssetNotFound)
	}
}

// A publish whose content is already content-addressed in R2 must report that
// it reused the object rather than claiming an upload.
func TestDataPublishJSONReportsReusedObjectTruthfully(t *testing.T) {
	src, content := writeDataPublishJSONSource(t)
	digest := sha256.Sum256(content)
	wantHash := hex.EncodeToString(digest[:])
	r2Client := &fakeDataPublishR2{objects: map[string][]byte{
		r2keys.NamedAsset(wantHash): content,
	}}
	setupDataPublishTest(t, r2Client)

	output := executeDataPublishForTest(t, r2Client, src, "--json")

	var receipt publishedAssetReceipt
	if err := json.Unmarshal(output.Bytes(), &receipt); err != nil {
		t.Fatalf("decode receipt: %v; output: %q", err, output.String())
	}
	if receipt.Uploaded {
		t.Errorf("uploaded = true for pre-existing object %s", receipt.R2Key)
	}
	if receipt.ContentHash != wantHash || receipt.R2Key != r2keys.NamedAsset(wantHash) {
		t.Fatalf("receipt = %+v", receipt)
	}
	if got := r2Client.objects[receipt.R2Key]; !bytes.Equal(got, content) {
		t.Fatalf("pre-existing object was disturbed: got %q", got)
	}
}

// Without --json the human receipt must survive: usable text naming the asset
// and target path, and not a JSON document. The exact wording is deliberately
// not pinned.
func TestDataPublishWithoutJSONKeepsHumanReceipt(t *testing.T) {
	src, _ := writeDataPublishJSONSource(t)
	r2Client := &fakeDataPublishR2{objects: make(map[string][]byte)}
	setupDataPublishTest(t, r2Client)

	output := executeDataPublishForTest(t, r2Client, src, "--json=false")

	out := output.String()
	if !strings.Contains(out, dataPublishJSONTestName) {
		t.Errorf("human output missing asset name: %q", out)
	}
	if !strings.Contains(out, dataPublishJSONTestTargetPath) {
		t.Errorf("human output missing target path: %q", out)
	}
	if !strings.Contains(out, "asset:"+dataPublishJSONTestName) {
		t.Errorf("human output missing consumer ref: %q", out)
	}
	var parsed map[string]any
	if err := json.Unmarshal(output.Bytes(), &parsed); err == nil {
		t.Fatalf("human output became JSON: %q", out)
	}
}

// Truncated or undecodable receipts must fail the command instead of exiting
// zero with output a machine caller cannot parse.
func TestDataPublishJSONPropagatesEncoderFailure(t *testing.T) {
	src, _ := writeDataPublishJSONSource(t)
	setupDataPublishTest(t, &fakeDataPublishR2{objects: make(map[string][]byte)})
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousJSON := dataJSON
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		dataJSON = previousJSON
	})
	rootCmd.SetOut(errDataPublishWriter{})
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs([]string{"data", "publish", src, "--name", dataPublishJSONTestName,
		"--target-path", dataPublishJSONTestTargetPath, "--json"})
	if _, err := rootCmd.ExecuteC(); !errors.Is(err, errDataPublishWriteFailed) {
		t.Fatalf("data publish error = %v, want %v", err, errDataPublishWriteFailed)
	}
}

var errDataPublishWriteFailed = errors.New("write failed")

type errDataPublishWriter struct{}

func (errDataPublishWriter) Write([]byte) (int, error) { return 0, errDataPublishWriteFailed }
