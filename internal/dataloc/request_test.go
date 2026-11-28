package dataloc

import (
	"testing"
)

func TestCreateDataRequestAndList(t *testing.T) {
	db := setupTestDB(t)

	req, err := CreateDataRequest(db, CreateRequestParams{
		Host:     "host-alpha",
		Asset:    DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3-8B"},
		Revision: "main",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	if req.Status != RequestPending {
		t.Fatalf("status = %s, want %s", req.Status, RequestPending)
	}

	requests, err := ListDataRequests(db, "host-alpha")
	if err != nil {
		t.Fatalf("ListDataRequests: %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(requests))
	}
	if requests[0].Asset.ID != "meta-llama/Llama-3-8B" {
		t.Fatalf("asset ID = %q", requests[0].Asset.ID)
	}
}

func TestDataRequestLifecycle(t *testing.T) {
	db := setupTestDB(t)

	req, err := CreateDataRequest(db, CreateRequestParams{
		Host:  "host-beta",
		Asset: DataAsset{Kind: AssetHFDataset, ID: "HuggingFaceFW/fineweb"},
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}

	execution, err := NewRemoteExecution("host-beta")
	if err != nil {
		t.Fatalf("NewRemoteExecution: %v", err)
	}
	if err := MarkDataRequestRunning(db, req.ID, execution); err != nil {
		t.Fatalf("MarkDataRequestRunning: %v", err)
	}
	entry := HostDataEntry{
		Host:      "host-beta",
		Asset:     DataAsset{Kind: AssetHFDataset, ID: "HuggingFaceFW/fineweb"},
		Path:      "/home/test/.cache/huggingface/hub/datasets--HuggingFaceFW--fineweb",
		SizeBytes: 1234,
	}
	settled, err := SettleDataRequestCompleted(db, req.ID, entry)
	if err != nil {
		t.Fatalf("SettleDataRequestCompleted: %v", err)
	}
	if !settled {
		t.Fatalf("SettleDataRequestCompleted lost the compare-and-swap on a running request")
	}

	got, err := GetDataRequest(db, req.ID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestCompleted {
		t.Fatalf("status = %s, want %s", got.Status, RequestCompleted)
	}
	if got.RemotePath != entry.Path {
		t.Fatalf("remote_path = %q, want %q", got.RemotePath, entry.Path)
	}
	if got.SizeBytes != entry.SizeBytes {
		t.Fatalf("size_bytes = %d, want %d", got.SizeBytes, entry.SizeBytes)
	}
	if got.StartedAt == nil || got.CompletedAt == nil {
		t.Fatalf("expected started_at and completed_at to be populated")
	}
	if got.RemoteHost != execution.Host || got.RemoteRunID != execution.RunID {
		t.Fatalf("run custody = %s/%s, want %s/%s", got.RemoteHost, got.RemoteRunID, execution.Host, execution.RunID)
	}
	if got.BoundAt == nil {
		t.Fatalf("expected bound_at to be populated with the running transition")
	}
	boundExec, binding := got.Binding()
	if binding != BindingValid {
		t.Fatalf("binding state = %d, want valid", binding)
	}
	if boundExec != execution {
		t.Fatalf("binding = %+v, want %+v", boundExec, execution)
	}
}

func TestSettlePendingDataRequestFailed(t *testing.T) {
	db := setupTestDB(t)
	pending, err := CreateDataRequest(db, CreateRequestParams{
		Host: "host-alpha", Asset: DataAsset{Kind: AssetHFModel, ID: "gpt2"},
	})
	if err != nil {
		t.Fatalf("CreateDataRequest pending: %v", err)
	}
	settled, err := SettlePendingDataRequestFailed(db, pending.ID, "run identity unavailable")
	if err != nil || !settled {
		t.Fatalf("SettlePendingDataRequestFailed(pending): settled=%v err=%v", settled, err)
	}
	got, err := GetDataRequest(db, pending.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != RequestFailed || got.Error != "run identity unavailable" || got.CompletedAt == nil {
		t.Fatalf("failed pending request = %+v", got)
	}
	if got.RemoteRunID != "" || got.StartedAt != nil {
		t.Fatalf("pre-start failure invented remote custody: %+v", got)
	}

	running, err := CreateDataRequest(db, CreateRequestParams{
		Host: "host-beta", Asset: DataAsset{Kind: AssetHFModel, ID: "gpt2"},
	})
	if err != nil {
		t.Fatalf("CreateDataRequest running: %v", err)
	}
	execution := RemoteExecution{Host: "host-beta", RunID: "1794560000-0000000000000001"}
	if err := MarkDataRequestRunning(db, running.ID, execution); err != nil {
		t.Fatal(err)
	}
	settled, err = SettlePendingDataRequestFailed(db, running.ID, "binding outcome uncertain")
	if err != nil || settled {
		t.Fatalf("pending-only settlement touched running request: settled=%v err=%v", settled, err)
	}
	got, err = GetDataRequest(db, running.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != RequestRunning || got.RemoteRunID != execution.RunID {
		t.Fatalf("running custody changed: %+v", got)
	}
}

func TestMarkDataRequestFailed(t *testing.T) {
	db := setupTestDB(t)

	req, err := CreateDataRequest(db, CreateRequestParams{
		Host:  "host-gamma",
		Asset: DataAsset{Kind: AssetHFModel, ID: "google/gemma-2b"},
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}

	execution, err := NewRemoteExecution("host-gamma")
	if err != nil {
		t.Fatalf("NewRemoteExecution: %v", err)
	}
	if err := MarkDataRequestRunning(db, req.ID, execution); err != nil {
		t.Fatalf("MarkDataRequestRunning: %v", err)
	}
	settled, err := SettleDataRequestFailed(db, req.ID, "missing credentials")
	if err != nil {
		t.Fatalf("SettleDataRequestFailed: %v", err)
	}
	if !settled {
		t.Fatalf("SettleDataRequestFailed lost the compare-and-swap on a running request")
	}

	got, err := GetDataRequest(db, req.ID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestFailed {
		t.Fatalf("status = %s, want %s", got.Status, RequestFailed)
	}
	if got.Error != "missing credentials" {
		t.Fatalf("error = %q", got.Error)
	}
	if got.CompletedAt == nil {
		t.Fatalf("completed_at should be populated")
	}
}

func TestDataRequestBindingCannotBeReassignedOrResurrected(t *testing.T) {
	for _, status := range []RequestStatus{RequestRunning, RequestCompleted, RequestFailed} {
		t.Run(string(status), func(t *testing.T) {
			database := setupTestDB(t)
			request, err := CreateDataRequest(database, CreateRequestParams{
				Host: "host-alpha", Asset: DataAsset{Kind: AssetHFModel, ID: "gpt2"},
			})
			if err != nil {
				t.Fatal(err)
			}
			first := RemoteExecution{Host: "host-alpha", RunID: "1794560000-0000000000000001"}
			if err := MarkDataRequestRunning(database, request.ID, first); err != nil {
				t.Fatal(err)
			}
			switch status {
			case RequestCompleted:
				if settled, err := SettleDataRequestCompleted(database, request.ID, HostDataEntry{Host: first.Host, Asset: request.Asset, Path: "/cache/gpt2"}); err != nil || !settled {
					t.Fatalf("complete original run: settled=%v error=%v", settled, err)
				}
			case RequestFailed:
				if settled, err := SettleDataRequestFailed(database, request.ID, "recorded exit 1"); err != nil || !settled {
					t.Fatalf("fail original run: settled=%v error=%v", settled, err)
				}
			}
			second := RemoteExecution{Host: first.Host, RunID: "1794560000-0000000000000002"}
			if err := MarkDataRequestRunning(database, request.ID, second); err == nil {
				t.Fatal("request accepted a replacement execution after its first running transition")
			}
			got, err := GetDataRequest(database, request.ID)
			if err != nil {
				t.Fatal(err)
			}
			binding, state := got.Binding()
			if got.Status != status || state != BindingValid || binding != first {
				t.Fatalf("original custody changed: status=%s binding=%+v state=%v", got.Status, binding, state)
			}
		})
	}
}
