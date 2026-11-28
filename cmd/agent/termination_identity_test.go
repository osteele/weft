package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

// This subprocess entry also supplies the controller audit regression with
// bytes emitted by the actual native writer, not a reconstructed marker.
func TestNativeTerminationPublicationProcess(t *testing.T) {
	root := os.Getenv("WEFT_TEST_NATIVE_ROOT")
	if root == "" {
		return
	}
	supervisorMarkerDir = root
	mode := os.Getenv("WEFT_TEST_NATIVE_MODE")
	if mode != "supervisor-child" {
		manifest := cloud.CampaignManifest{Provider: os.Getenv("WEFT_TEST_MANIFEST_PROVIDER")}
		if value := os.Getenv("WEFT_TEST_MANIFEST_RUNTIME_OVERRIDE"); value != "" {
			manifest.Env = map[string]string{"CONTAINER_ID": value}
		}
		admitTerminationIdentity(manifest)
	}
	switch mode {
	case "reexec":
		cmd := heartbeatSidecarCmd(os.Args[0], heartbeatSidecarArgs{
			R2Bucket: "private", InstanceID: 42, DiskPath: root,
			Identity: nativeTerminationIdentity, SelfDestructCmd: "native-destroy",
		})
		// Re-exec the test binary rather than a separately built agent. Keep
		// the production builder's environment and sidecar arguments intact.
		cmd.Args = append([]string{os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$", "--"}, cmd.Args[1:]...)
		cmd.Env = append(cmd.Env, "WEFT_TEST_NATIVE_MODE=supervisor-child")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("sidecar re-exec: %v\n%s", err, out)
		}
	case "supervisor", "supervisor-child":
		parsed := heartbeatSidecarArgs{R2Bucket: "private", InstanceID: 42, DiskPath: root}
		if mode == "supervisor-child" {
			for i, arg := range os.Args {
				if arg == "--" {
					var err error
					parsed, err = parseHeartbeatSidecarArgs(os.Args[i+2:])
					if err != nil {
						t.Fatal(err)
					}
					break
				}
			}
		}
		fireSupervisorVerdict(parsed, "native-destroy", supervisorVerdict{
			phase: "running:7", jobID: 7, reason: db.TerminationReasonDiskFull, detail: "private test",
		})
	case "failure":
		terminateInstanceWithReason("private", 42, "native-destroy", "running:7", 7, db.TerminationReasonDiskFull, "private test")
	case "rescue":
		reexecuteSelfDestructRescue(heartbeatSidecarArgs{R2Bucket: "private", InstanceID: 42}, "native-destroy")
	default:
		selfDestruct(selfDestructOpts{
			Bucket: "private", InstanceID: "42", SelfDestructCmd: "native-destroy",
			TerminalStatus: db.LaunchStatusCompleted, Phase: "completed", JobID: 7,
		})
	}
}

func nativePublicationEnv(t *testing.T) (string, []string) {
	t.Helper()
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	scripts := map[string]string{
		"rclone": `#!/bin/sh
if [ "$1" = rcat ]; then
  case "$2" in
    */termination-intent.json) cat >> "$WEFT_TEST_NATIVE_ROOT/publications"; printf '\n' >> "$WEFT_TEST_NATIVE_ROOT/publications" ;;
    *) cat >/dev/null ;;
  esac
fi
`,
		"native-destroy": `#!/bin/sh
if [ "$WEFT_TEST_DESTROY_FAIL" = always ]; then exit 1; fi
if [ "$WEFT_TEST_DESTROY_FAIL" = once ] && [ ! -f "$WEFT_TEST_NATIVE_ROOT/attempted" ]; then
  touch "$WEFT_TEST_NATIVE_ROOT/attempted"
  exit 1
fi
exit 0
`,
		"ps": "#!/bin/sh\nexit 0\n",
		"df": "#!/bin/sh\nexit 0\n",
	}
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// Do not inherit credentials, provider metadata, or global configuration.
	return root, []string{"PATH=" + bin + ":/usr/bin:/bin", "HOME=" + root, "WEFT_TEST_NATIVE_ROOT=" + root}
}

func readNativePublications(t *testing.T, root string) []instanceintent.Marker {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "publications"))
	if err != nil {
		t.Fatal(err)
	}
	var markers []instanceintent.Marker
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var marker instanceintent.Marker
		if err := json.Unmarshal([]byte(line), &marker); err != nil {
			t.Fatalf("decode publication %q: %v", line, err)
		}
		markers = append(markers, marker)
	}
	return markers
}

func TestNativeTerminationIdentityPublication(t *testing.T) {
	cases := []struct {
		name, provider, manifest, vast, runpod, override, wantProvider, wantID string
	}{
		{"vast", "vastai", "vastai", "58220354", "", "", "vastai", "58220354"},
		{"runpod", "runpod", "runpod", "", "pod-exact", "", "runpod", "pod-exact"},
		{"no declaration", "", "vastai", "58220354", "", "", "", ""},
		{"unknown provider", "unknown", "unknown", "58220354", "", "", "", ""},
		{"missing runtime", "vastai", "vastai", "", "", "", "", ""},
		{"foreign namespace", "runpod", "runpod", "58220354", "", "", "", ""},
		{"conflicting namespaces", "vastai", "vastai", "58220354", "pod-other", "", "", ""},
		{"foreign manifest", "vastai", "runpod", "58220354", "", "", "", ""},
		{"missing manifest provider", "vastai", "", "58220354", "", "", "", ""},
		{"manifest runtime override", "vastai", "vastai", "58220354", "", "other", "", ""},
	}
	for _, tc := range cases {
		for _, mode := range []string{"normal", "failure", "supervisor", "reexec"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				root, env := nativePublicationEnv(t)
				cmd := exec.Command(os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$")
				cmd.Env = append(env, cloud.AdmissionProviderEnv+"="+tc.provider,
					"CONTAINER_ID="+tc.vast, "RUNPOD_POD_ID="+tc.runpod,
					"WEFT_TEST_MANIFEST_PROVIDER="+tc.manifest, "WEFT_TEST_NATIVE_MODE="+mode,
					"WEFT_TEST_MANIFEST_RUNTIME_OVERRIDE="+tc.override)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("native publication: %v\n%s", err, out)
				}
				markers := readNativePublications(t, root)
				assertNativeHistory(t, markers, tc.wantProvider, tc.wantID, instanceintent.StateSucceeded, 1)
			})
		}
	}
}

func assertNativeHistory(t *testing.T, markers []instanceintent.Marker, provider, id string, state instanceintent.State, attempts int) {
	t.Helper()
	if len(markers) < 4 || markers[0].State != instanceintent.StateOpen || markers[1].State != instanceintent.StateDestroying {
		t.Fatalf("missing requested/destroying publications: %+v", markers)
	}
	for _, marker := range markers {
		if marker.Provider != provider || marker.ProviderInstanceID != id || marker.RequestedAtUnix <= 0 || marker.RequestedAtUnix != markers[0].RequestedAtUnix {
			t.Fatalf("identity/decision changed in publication: %+v", marker)
		}
	}
	last := markers[len(markers)-1]
	if last.State != state || last.DestroyAttempts != attempts {
		t.Fatalf("final publication: %+v", last)
	}
	if state == instanceintent.StateSucceeded && (last.DestroySucceededAtUnix < last.DestroyStartedAtUnix || last.DestroySucceededAtUnix <= 0 || last.LastError != "") {
		t.Fatalf("success lacks positive date or retains error: %+v", last)
	}
}

func TestNativeTerminationRetryRetainsBinding(t *testing.T) {
	for _, fail := range []string{"once", "always"} {
		t.Run(fail, func(t *testing.T) {
			root, env := nativePublicationEnv(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$")
			cmd.Env = append(env, "WEFT_ADMISSION_PROVIDER=runpod", "RUNPOD_POD_ID=retry-pod",
				"WEFT_TEST_MANIFEST_PROVIDER=runpod", "WEFT_TEST_NATIVE_MODE=reexec", "WEFT_TEST_DESTROY_FAIL="+fail)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("retry publication: %v\n%s", err, out)
			}
			markers := readNativePublications(t, root)
			state, attempts := instanceintent.StateSucceeded, 2
			if fail == "always" {
				state, attempts = instanceintent.StateFailed, 3
			}
			assertNativeHistory(t, markers, "runpod", "retry-pod", state, attempts)
			foundError := false
			for _, marker := range markers {
				foundError = foundError || (marker.DestroyAttempts > 0 && marker.LastError != "")
			}
			if !foundError {
				t.Fatal("failed attempt was not published")
			}
			if fail == "always" && markers[len(markers)-1].DestroySucceededAtUnix != 0 {
				t.Fatal("exhausted retry fabricated success")
			}
		})
	}
}

func TestNativeRescueDoesNotReplacePredecessorIntent(t *testing.T) {
	root, env := nativePublicationEnv(t)
	path := filepath.Join(root, "publications")
	previous := exec.Command(os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$")
	previous.Env = append(env, "WEFT_ADMISSION_PROVIDER=vastai", "CONTAINER_ID=predecessor",
		"WEFT_TEST_MANIFEST_PROVIDER=vastai", "WEFT_TEST_NATIVE_MODE=normal")
	if out, err := previous.CombinedOutput(); err != nil {
		t.Fatalf("predecessor publication: %v\n%s", err, out)
	}
	predecessor, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$")
	cmd.Env = append(env, "WEFT_ADMISSION_PROVIDER=vastai", "CONTAINER_ID=successor",
		"WEFT_TEST_MANIFEST_PROVIDER=vastai", "WEFT_TEST_NATIVE_MODE=rescue")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("rescue: %v\n%s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != string(predecessor) {
		t.Fatalf("rescue replaced predecessor intent: %q, %v", data, err)
	}
}
