package main

import (
	"os"
	"os/exec"
	"testing"

	"github.com/osteele/weft/internal/instanceintent"
)

func TestNativeTerminationHandoffCannotUpgradeOrRebindIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, inherited string
	}{
		{"explicitly unbound", `{}`},
		{"foreign resource", `{"provider":"vastai","provider_instance_id":"predecessor"}`},
		{"foreign provider", `{"provider":"runpod","provider_instance_id":"runtime-exact"}`},
		{"partial binding", `{"provider_instance_id":"runtime-exact"}`},
		{"malformed", `{`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, env := nativePublicationEnv(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestNativeTerminationPublicationProcess$")
			cmd.Env = append(env, "WEFT_ADMISSION_PROVIDER=vastai", "CONTAINER_ID=runtime-exact",
				"WEFT_TEST_MANIFEST_PROVIDER=vastai", "WEFT_TEST_NATIVE_MODE=reexec",
				terminationIdentityEnv+"="+tc.inherited)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("handoff publication: %v\n%s", err, out)
			}
			assertNativeHistory(t, readNativePublications(t, root), "", "", instanceintent.StateSucceeded, 1)
		})
	}
}
