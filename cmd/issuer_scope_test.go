package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/edgeview"
	"github.com/osteele/weft/internal/issuer"
	"github.com/spf13/cobra"
)

// issuerJobDoc is the part of a version-1 job JSON object these tests read.
type issuerJobDoc struct {
	JobID  string               `json:"job_id"`
	Host   string               `json:"host"`
	Status string               `json:"status"`
	Source *edgeview.Provenance `json:"source"`
	Issuer *issuer.Envelope     `json:"issuer"`
}

const issuerExecHostFixture = "gpu-exec-fixture"

func runHubJobJSON(t *testing.T, run func(*cobra.Command) error) issuerJobDoc {
	t.Helper()
	cmd := commandForTest(t)
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	if err := run(cmd); err != nil {
		t.Fatalf("hub command: %v; stderr=%s", err, &errOut)
	}
	if strings.Contains(errOut.String(), "issuer scope unknown") {
		t.Fatalf("file-backed ledger reported unknown issuer: %s", &errOut)
	}
	var doc issuerJobDoc
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode hub JSON: %v\n%s", err, &out)
	}
	return doc
}

func hubStatusJobJSON(t *testing.T, jobID string) issuerJobDoc {
	t.Helper()
	restoreStatusFlags(t)
	statusJSON, statusNoSync = true, true
	return runHubJobJSON(t, func(cmd *cobra.Command) error { return runStatus(cmd, []string{jobID}) })
}

func hubInfoJobJSON(t *testing.T, jobID string) issuerJobDoc {
	t.Helper()
	restoreJobInfoFlags(t)
	jobInfoJSON, jobInfoNoSync = true, true
	return runHubJobJSON(t, func(cmd *cobra.Command) error { return runJobInfo(cmd, []string{jobID}) })
}

func emitReceiptJSON(t *testing.T, database *sql.DB, job *db.Job, decision string, accepted, deduplicated bool) runSubmissionReceipt {
	t.Helper()
	cmd := commandForTest(t)
	var out bytes.Buffer
	cmd.SetOut(&out)
	if err := emitRunReceiptForJob(cmd, database, job, decision, accepted, deduplicated, "assignment-7"); err != nil {
		t.Fatalf("emit receipt: %v", err)
	}
	var receipt runSubmissionReceipt
	if err := json.Unmarshal(out.Bytes(), &receipt); err != nil {
		t.Fatalf("decode receipt: %v\n%s", err, &out)
	}
	return receipt
}

func requireSameIssuer(t *testing.T, label string, want, got *issuer.Envelope) {
	t.Helper()
	if same, known := issuer.SameScope(want, got); !known || !same {
		t.Fatalf("%s issuer = %+v, want same scope as %+v (known=%t)", label, got, want, known)
	}
}

// TestIssuerScopeAgreesAcrossStatusInfoAndReceiptsOnOneLedger: on one host and
// one ledger root, status, info, and acceptance/deduplication receipts (from
// the recording handle and from a fresh handle, as after a restart) name one
// scope. That scope is the issuing control plane, not the job's execution
// host, and naming it changes neither the decision nor the job.
func TestIssuerScopeAgreesAcrossStatusInfoAndReceiptsOnOneLedger(t *testing.T) {
	stubEmptyQueueStatus(t)
	withoutUsageHints(t)
	hostname, err := os.Hostname()
	if err != nil {
		t.Skipf("hostname unavailable: %v", err)
	}
	if hostname == issuerExecHostFixture {
		t.Skip("test host is named like the execution-host fixture")
	}
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 42, issuerExecHostFixture, t.TempDir(), "true", "issuer fixture", ""); err != nil {
		t.Fatal(err)
	}
	before := time.Now()

	status := hubStatusJobJSON(t, "wj42")
	info := hubInfoJobJSON(t, "wj42")
	job, err := db.GetJobByID(database, 42)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: job=%v err=%v", job, err)
	}
	queued := emitReceiptJSON(t, database, job, "queued", false, false)
	restarted, err := db.OpenForReading()
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	deduplicated := emitReceiptJSON(t, restarted, job, "deduplicated", false, true)
	after := time.Now()

	if status.Issuer == nil {
		t.Fatal("hub status JSON omitted the issuer for a file-backed ledger")
	}
	wantNamespace, err := issuer.LedgerNamespace(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	if status.Issuer.ControlPlaneHost != hostname || status.Issuer.StateNamespace != wantNamespace || status.Issuer.Coverage != issuer.CoverageLocalLedger {
		t.Fatalf("status issuer = %+v, want host %q namespace %q", status.Issuer, hostname, wantNamespace)
	}
	requireSameIssuer(t, "info", status.Issuer, info.Issuer)
	requireSameIssuer(t, "queued receipt", status.Issuer, queued.Issuer)
	requireSameIssuer(t, "deduplicated receipt", status.Issuer, deduplicated.Issuer)
	for label, env := range map[string]*issuer.Envelope{"status": status.Issuer, "info": info.Issuer, "queued": queued.Issuer, "deduplicated": deduplicated.Issuer} {
		if env.ObservedAt.Before(before) || env.ObservedAt.After(after) {
			t.Fatalf("%s observed_at %s is outside this observation [%s, %s]", label, env.ObservedAt, before, after)
		}
	}

	// The execution target is a different fact from the issuing control plane.
	if deduplicated.SelectedHost != issuerExecHostFixture || deduplicated.Issuer.ControlPlaneHost == deduplicated.SelectedHost {
		t.Fatalf("receipt selected_host=%q issuer host=%q; execution target leaked into issuer", deduplicated.SelectedHost, deduplicated.Issuer.ControlPlaneHost)
	}
	if status.Host == status.Issuer.ControlPlaneHost || info.Host == info.Issuer.ControlPlaneHost {
		t.Fatalf("job host %q/%q was reported as the issuer", status.Host, info.Host)
	}

	// Scope grants nothing: decisions are unchanged and the job stays queued.
	if deduplicated.PlacementDecision != "deduplicated" || !deduplicated.Deduplicated || deduplicated.AcceptedImmediately {
		t.Fatalf("deduplicated receipt decision changed: %+v", deduplicated)
	}
	if queued.PlacementDecision != "queued" || queued.Deduplicated || queued.AcceptedImmediately || queued.ExecutionSource != nil {
		t.Fatalf("queued receipt decision changed: %+v", queued)
	}
	reread, err := db.GetJobByID(database, 42)
	if err != nil || reread == nil {
		t.Fatalf("reread job: %v", err)
	}
	if reread.EffectiveStatus() != db.StatusQueued || reread.Host != issuerExecHostFixture {
		t.Fatalf("issuing receipts changed the job: status=%s host=%q", reread.EffectiveStatus(), reread.Host)
	}
}

// TestIssuerScopeSeparatesLedgerRootsWithOverlappingJobIDs: two state roots on
// one host both hold wj42; only the issuer namespace tells them apart.
func TestIssuerScopeSeparatesLedgerRootsWithOverlappingJobIDs(t *testing.T) {
	stubEmptyQueueStatus(t)
	withoutUsageHints(t)
	type root struct {
		path     string
		database *sql.DB
	}
	var roots []root
	for range 2 {
		database := db.SetupTestDB(t)
		if err := db.RecordQueuedWithGPUAndID(database, 42, issuerExecHostFixture, t.TempDir(), "true", "overlapping id", ""); err != nil {
			t.Fatal(err)
		}
		roots = append(roots, root{path: db.Path(), database: database})
	}
	var statuses []issuerJobDoc
	var receipts []runSubmissionReceipt
	for _, r := range roots {
		restore := db.SetDBPath(r.path)
		statuses = append(statuses, hubStatusJobJSON(t, "wj42"))
		restore()
		job, err := db.GetJobByID(r.database, 42)
		if err != nil || job == nil {
			t.Fatalf("GetJobByID: job=%v err=%v", job, err)
		}
		receipts = append(receipts, emitReceiptJSON(t, r.database, job, "deduplicated", false, true))
	}
	for i := range roots {
		if statuses[i].JobID != "wj42" || receipts[i].JobID != "wj42" {
			t.Fatalf("fixture lost overlapping job id: status=%q receipt=%q", statuses[i].JobID, receipts[i].JobID)
		}
		requireSameIssuer(t, "receipt vs status on one root", statuses[i].Issuer, receipts[i].Issuer)
	}
	if same, known := issuer.SameScope(statuses[0].Issuer, statuses[1].Issuer); !known || same {
		t.Fatalf("distinct ledger roots: same=%t known=%t (%+v vs %+v)", same, known, statuses[0].Issuer, statuses[1].Issuer)
	}
	if statuses[0].Issuer.ControlPlaneHost != statuses[1].Issuer.ControlPlaneHost {
		t.Fatal("one host reported two issuing host names")
	}
}

// TestIssuerScopeAgreesThroughSymlinkedStateRoot: a handle opened through a
// symlinked state directory names the same ledger as the direct handle.
func TestIssuerScopeAgreesThroughSymlinkedStateRoot(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 42, issuerExecHostFixture, t.TempDir(), "true", "alias", ""); err != nil {
		t.Fatal(err)
	}
	path := db.Path()
	alias := filepath.Join(t.TempDir(), "state-alias")
	if err := os.Symlink(filepath.Dir(path), alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	aliased, err := sql.Open("sqlite", "file:"+filepath.Join(alias, filepath.Base(path))+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer aliased.Close()
	job, err := db.GetJobByID(aliased, 42)
	if err != nil || job == nil {
		t.Fatalf("read job through alias: job=%v err=%v", job, err)
	}
	direct := emitReceiptJSON(t, database, job, "deduplicated", false, true)
	viaAlias := emitReceiptJSON(t, aliased, job, "deduplicated", false, true)
	requireSameIssuer(t, "aliased receipt", direct.Issuer, viaAlias.Issuer)
}

func TestEmitRunReceiptRejectsUnscopedOrMalformedIssuer(t *testing.T) {
	database := db.SetupTestDB(t)
	valid, err := issuer.ObserveLedger(context.Background(), database, "hub-fixture", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	malformed := *valid
	malformed.StateNamespace = "/Users/someone/.local/state/weft/jobs.db"
	for _, tt := range []struct {
		name    string
		receipt runSubmissionReceipt
	}{
		{"refusal names no durable job", runSubmissionReceipt{PlacementDecision: "not_accepted", Issuer: valid, Rejection: &runRejection{Code: "host_offline"}}},
		{"malformed namespace", runSubmissionReceipt{PlacementDecision: "queued", JobID: "wj42", Issuer: &malformed}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cmd := commandForTest(t)
			var out bytes.Buffer
			cmd.SetOut(&out)
			if err := emitRunReceipt(cmd, tt.receipt); err == nil {
				t.Fatal("receipt with unscoped or malformed issuer was emitted")
			}
			if out.Len() != 0 {
				t.Fatalf("invalid receipt reached stdout: %s", &out)
			}
		})
	}
}

func readIssuerStatusEdge(t *testing.T, em *edgeMirrorRuntime) issuerJobDoc {
	t.Helper()
	setStatusEdgeFlags(t)
	statusJSON = true
	stdout, stderr, err := captureEdgeCmd(t, "status", func(cmd *cobra.Command) error {
		return runJobStatusEdge(cmd, []string{"wj42"}, em)
	})
	if err != nil {
		t.Fatalf("edge status: %v; stderr=%s", err, stderr)
	}
	var doc issuerJobDoc
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func readIssuerInfoEdge(t *testing.T, em *edgeMirrorRuntime) issuerJobDoc {
	t.Helper()
	setJobInfoEdgeFlags(t)
	jobInfoJSON = true
	stdout, stderr, err := captureEdgeCmd(t, "info", func(cmd *cobra.Command) error {
		return runJobInfoEdge(cmd, []string{"wj42"}, em)
	})
	if err != nil {
		t.Fatalf("edge info: %v; stderr=%s", err, stderr)
	}
	var doc issuerJobDoc
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

// TestMirroredJobViewsRetainHubIssuer: an edge renders the hub's envelope
// exactly, including its observation time, beside its own transport source,
// and never stamps its own host or read time.
func TestMirroredJobViewsRetainHubIssuer(t *testing.T) {
	withoutUsageHints(t)
	readStatus, readInfo := readIssuerStatusEdge, readIssuerInfoEdge

	t.Run("published envelope is rendered unchanged", func(t *testing.T) {
		_, deps := seedJobDetailFixture(t)
		observed := time.Date(2026, 3, 4, 5, 6, 7, 8, time.UTC)
		hubScope, err := issuer.ObserveLedger(context.Background(), deps.DB, "hub-fixture", observed)
		if err != nil {
			t.Fatal(err)
		}
		deps.Issuer = hubScope
		em := edgeTestRuntime(t, deps)
		for label, doc := range map[string]issuerJobDoc{"status": readStatus(t, em), "info": readInfo(t, em)} {
			got := doc.Issuer
			if got == nil || got.APIVersion != hubScope.APIVersion || got.ControlPlaneHost != "hub-fixture" ||
				got.StateNamespace != hubScope.StateNamespace || !got.ObservedAt.Equal(observed) || got.Coverage != hubScope.Coverage {
				t.Fatalf("%s mirrored issuer = %+v, want hub envelope %+v", label, got, hubScope)
			}
			// Transport provenance is kept separately and does not rewrite scope.
			if doc.Source == nil || doc.Source.HubHost != "test-hub" {
				t.Fatalf("%s lost transport provenance: %+v", label, doc.Source)
			}
		}
	})

	t.Run("publication observes once on the hub", func(t *testing.T) {
		_, deps := seedJobDetailFixture(t)
		deps.HubHost = "test-hub"
		wantNamespace, err := issuer.LedgerNamespace(context.Background(), deps.DB)
		if err != nil {
			t.Fatal(err)
		}
		em := edgeTestRuntime(t, deps)
		status, info := readStatus(t, em), readInfo(t, em)
		if status.Issuer == nil || status.Issuer.ControlPlaneHost != "test-hub" || status.Issuer.StateNamespace != wantNamespace {
			t.Fatalf("published issuer = %+v, want test-hub %s", status.Issuer, wantNamespace)
		}
		if status.Source == nil || status.Issuer.ObservedAt.After(status.Source.PublishedAt) {
			t.Fatalf("issuer observed_at %v is later than publication %+v; the edge restamped it", status.Issuer.ObservedAt, status.Source)
		}
		if info.Issuer == nil || !info.Issuer.ObservedAt.Equal(status.Issuer.ObservedAt) {
			t.Fatalf("status and info sections of one publication disagree: %+v vs %+v", status.Issuer, info.Issuer)
		}
		again := readStatus(t, em)
		if again.Issuer == nil || !again.Issuer.ObservedAt.Equal(status.Issuer.ObservedAt) {
			t.Fatalf("re-reading the same publication changed observed_at: %+v vs %+v", again.Issuer, status.Issuer)
		}
	})
}

// TestMirroredJobViewWithoutValidIssuerStaysUnknown: a legacy publication
// without an issuer, or one with a malformed envelope, renders no issuer on
// the edge. Nothing is filled from the edge, the mirror hub_host, or the job.
func TestMirroredJobViewWithoutValidIssuerStaysUnknown(t *testing.T) {
	withoutUsageHints(t)
	_, deps := seedJobDetailFixture(t)
	valid, err := issuer.ObserveLedger(context.Background(), deps.DB, "hub-fixture", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	malformed := *valid
	malformed.APIVersion = "weft.issuer.v0"
	malformedJSON, err := json.Marshal(&malformed)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		issuer string // raw JSON for both presentations; empty = absent
		warn   bool
	}{
		{"legacy publisher", "", false},
		{"invalid envelope", string(malformedJSON), true},
		{"non-object issuer", `"bad"`, true},
		{"wrongly typed member", `{"api_version":"weft.issuer.v1","control_plane_host":"hub-fixture","state_namespace":"x","observed_at":12,"coverage":"local_ledger"}`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			transport, err := edge.NewFSTransport(filepath.Join(t.TempDir(), "view"))
			if err != nil {
				t.Fatal(err)
			}
			section := edgeview.JobDetailSection("wj42")
			manifest, err := edgeview.NewPublisher(transport, "legacy-hub", "legacy").Publish(context.Background(), map[string]edgeview.Producer{
				section: func(ctx context.Context) ([]byte, error) {
					view, err := buildJobDetailView(ctx, deps.DB, 42, true)
					if err != nil {
						return nil, err
					}
					body, err := marshalViewJSON(view)
					if err != nil || tt.issuer == "" {
						return body, err
					}
					var top map[string]json.RawMessage
					if err := json.Unmarshal(body, &top); err != nil {
						return nil, err
					}
					for _, name := range []string{"status", "info"} {
						var presentation map[string]json.RawMessage
						if err := json.Unmarshal(top[name], &presentation); err != nil {
							return nil, err
						}
						presentation["issuer"] = json.RawMessage(tt.issuer)
						patched, err := json.Marshal(presentation)
						if err != nil {
							return nil, err
						}
						top[name] = patched
					}
					return json.Marshal(top)
				},
			})
			if err != nil || len(manifest.Errors) != 0 {
				t.Fatalf("publish: manifest=%+v err=%v", manifest, err)
			}
			em := &edgeMirrorRuntime{reader: edgeview.NewReader(transport), staleAfter: 5 * time.Minute}
			info := readIssuerInfoEdge(t, em)
			if info.Issuer != nil {
				t.Fatalf("info rendered unknown issuer as %+v", info.Issuer)
			}
			setStatusEdgeFlags(t)
			statusJSON = true
			stdout, stderr, err := captureEdgeCmd(t, "status", func(cmd *cobra.Command) error {
				return runJobStatusEdge(cmd, []string{"wj42"}, em)
			})
			if err != nil {
				t.Fatalf("edge status: %v", err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal([]byte(stdout), &fields); err != nil {
				t.Fatal(err)
			}
			if raw, present := fields["issuer"]; present {
				t.Fatalf("unknown issuer was rendered as %s", raw)
			}
			if _, present := fields["source"]; !present {
				t.Fatal("mirror provenance was dropped")
			}
			if warned := strings.Contains(stderr, "issuer"); warned != tt.warn {
				t.Fatalf("issuer warning=%t, want %t; stderr=%s", warned, tt.warn, stderr)
			}
		})
	}
}
