package cmd

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/instanceintent"
)

func TestAuditRecognizesActualNativeTeardownPublication(t *testing.T) {
	// Build the native package's test executable once. Its subprocess entry
	// calls selfDestruct, using private paths and only external transport
	// stubs; no hand-built success marker crosses this package boundary.
	bin := filepath.Join(t.TempDir(), "native-publication.test")
	build := exec.Command("go", "test", "-c", "-o", bin, "./agent")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("compile native publication harness: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		name, provider, runtimeEnv, id, want string
	}{
		{"vast", "vastai", "CONTAINER_ID", "58220354", "gone"},
		{"runpod", "runpod", "RUNPOD_POD_ID", "exact-pod", "gone"},
		{"unbound", "", "CONTAINER_ID", "58220354", "unknown"},
		{"foreign namespace", "runpod", "CONTAINER_ID", "58220354", "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for name, script := range map[string]string{
				"rclone": `#!/bin/sh
if [ "$1" = rcat ]; then
  case "$2" in
    */termination-intent.json) cat > "$WEFT_TEST_NATIVE_ROOT/marker.json" ;;
    *) cat >/dev/null ;;
  esac
fi
`,
				"native-destroy": "#!/bin/sh\nexit 0\n",
			} {
				if err := os.WriteFile(filepath.Join(root, name), []byte(script), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command(bin, "-test.run=^TestNativeTerminationPublicationProcess$")
			cmd.Env = []string{
				"PATH=" + root + ":/usr/bin:/bin", "HOME=" + root,
				"WEFT_TEST_NATIVE_ROOT=" + root, "WEFT_TEST_NATIVE_MODE=normal",
				"WEFT_ADMISSION_PROVIDER=" + tc.provider, "WEFT_TEST_MANIFEST_PROVIDER=" + tc.provider,
				tc.runtimeEnv + "=" + tc.id,
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("native writer: %v\n%s", err, out)
			}
			data, err := os.ReadFile(filepath.Join(root, "marker.json"))
			if err != nil {
				t.Fatal(err)
			}
			var marker instanceintent.Marker
			if err := json.Unmarshal(data, &marker); err != nil {
				t.Fatal(err)
			}
			if marker.State != instanceintent.StateSucceeded || marker.DestroySucceededAtUnix <= 0 {
				t.Fatalf("native writer did not publish dated success: %s", data)
			}
			obs := instanceAuditProviderObservation{
				status: "not_found", attempted: true, observedAt: time.Unix(marker.DestroySucceededAtUnix+1, 0),
			}
			if got := auditResourceState(&marker, tc.id, obs); got != tc.want {
				t.Fatalf("native audit=%s want %s: %s", got, tc.want, data)
			}
			if got := auditResourceState(&marker, "successor-id", obs); got != "unknown" {
				t.Fatalf("predecessor marker certified successor: %s", got)
			}
			obs.observedAt = time.Unix(marker.DestroySucceededAtUnix-1, 0)
			if got := auditResourceState(&marker, tc.id, obs); got != "unknown" {
				t.Fatalf("stale observation certified teardown: %s", got)
			}
			if strings.Contains(string(data), "native-destroy") {
				t.Fatal("publication contains command rather than identity evidence")
			}
		})
	}
}
