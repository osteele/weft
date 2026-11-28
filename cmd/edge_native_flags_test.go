package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/edgeview"
)

func TestEdgeNativeFlagsHelperProcess(t *testing.T) {
	if os.Getenv("WEFT_EDGE_NATIVE_FLAGS_HELPER") != "1" {
		return
	}
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "weft", "config.toml"), ""))
	os.Args = []string{"weft", "status", "--json", "--edge-view-transport", os.Getenv("WEFT_EDGE_NATIVE_FLAGS_STORE"), "wj42"}
	if os.Getenv("WEFT_EDGE_NATIVE_ALLOW_STALE") == "1" {
		os.Args = append(os.Args, "--allow-stale")
	}
	if err := Execute(); err != nil {
		t.Fatal(err)
	}
}

func TestEdgeNativeFlagsPreserveFreshnessChoice(t *testing.T) {
	_, deps := seedJobDetailFixture(t)
	root := t.TempDir()
	store := filepath.Join(root, "view")
	transport, err := edge.NewFSTransport(store)
	if err != nil {
		t.Fatal(err)
	}
	section := edgeview.JobDetailSection("wj42")
	manifest, err := edgeview.NewPublisher(transport, "native-flag-fixture", "fixture-source").Publish(context.Background(), map[string]edgeview.Producer{
		section: func(ctx context.Context) ([]byte, error) { return produceJobDetailSection(ctx, deps, 42) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Errors) != 0 {
		t.Fatalf("publish job detail: %v", manifest.Errors)
	}
	stamp := manifest.Sections[section]
	stamp.PublishedAt = time.Now().Add(-10 * time.Minute)
	manifest.Sections[section] = stamp
	manifest.PublishedAt = stamp.PublishedAt
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := transport.Put(context.Background(), edgeview.ManifestKey, body); err != nil {
		t.Fatal(err)
	}
	configHome := filepath.Join(root, "config")
	if err := os.MkdirAll(filepath.Join(configHome, "weft"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configHome, "weft", "config.toml"), []byte("[edge]\nrole = \"edge\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, allowStale := range []string{"0", "1"} {
		t.Run("allow-stale="+allowStale, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEdgeNativeFlagsHelperProcess$")
			command.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "XDG_CONFIG_HOME=" + configHome, "WEFT_PPROF=0", "WEFT_EDGE_NATIVE_FLAGS_HELPER=1", "WEFT_EDGE_NATIVE_FLAGS_STORE=" + store, "WEFT_EDGE_NATIVE_ALLOW_STALE=" + allowStale}
			var stdout, stderr bytes.Buffer
			command.Stdout, command.Stderr = &stdout, &stderr
			runErr := command.Run()
			if allowStale == "0" {
				var blocked edgeGateJSON
				if err := json.NewDecoder(&stdout).Decode(&blocked); err != nil {
					t.Fatalf("decode refusal: %v; stderr=%s", err, &stderr)
				}
				if runErr == nil || blocked.Edge.Outcome != "blocked" {
					t.Fatalf("stale view admitted without consent: outcome=%+v err=%v", blocked, runErr)
				}
				return
			}
			if runErr != nil {
				t.Fatalf("explicit stale view refused: %v; stdout=%s stderr=%s", runErr, &stdout, &stderr)
			}
			var view jobPresentationView
			if err := json.NewDecoder(&stdout).Decode(&view); err != nil {
				t.Fatal(err)
			}
			if view.JobID != "wj42" || view.Source == nil || !view.Source.Stale || view.Source.HubHost != "native-flag-fixture" {
				t.Fatalf("stale view lost job identity or provenance: %+v", view)
			}
		})
	}
}
