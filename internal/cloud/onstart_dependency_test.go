package cloud

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOnStartDiscoversFreshUserLocalUV(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	home := filepath.Join(root, "home")
	for _, dir := range []string{bin, home} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"gcc", "unzip", "rclone"} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// The external installer succeeds into its documented default directory;
	// its parent shell must discover that binary without starting a login shell.
	curl := `#!/bin/sh
case "$*" in
 *https://astral.sh/uv/install.sh*)
 cat <<'INSTALL'
mkdir -p "$HOME/.local/bin"
printf '#!/bin/sh\nexit 0\n' > "$HOME/.local/bin/uv"
chmod 755 "$HOME/.local/bin/uv"
INSTALL
 exit 0;;
esac
while [ "$#" -gt 0 ]; do
 if [ "$1" = '--data' ]; then
  printf '%s\n' "$2" >> "$WEFT_STAGE_LOG"
  exit 0
 fi
 shift
done
printf 'unexpected external request\n' >&2
exit 1
`
	if err := os.WriteFile(filepath.Join(bin, "curl"), []byte(curl), 0o755); err != nil {
		t.Fatal(err)
	}
	stagesPath := filepath.Join(root, "stages")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// The script is written for bash (it reads ${PIPESTATUS[0]}) and providers
	// start it with bash; Debian and Ubuntu's sh is dash, which rejects it.
	cmd := exec.CommandContext(ctx, "bash", "-c", DefaultOnStartCmd)
	cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin", "HOME=" + home, "WEFT_STAGE_URL=https://stage.invalid", "WEFT_STAGE_LOG=" + stagesPath}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("OnStart: %v\n%s", err, out)
	}
	stages, err := os.ReadFile(stagesPath)
	if err != nil {
		t.Fatal(err)
	}
	observed := map[string]bool{}
	for _, line := range strings.Split(string(stages), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 {
			observed[fields[0]] = true
		}
	}
	if !observed["uv-ok"] || observed["uv-failed"] || !observed["onstart-deps-ready"] {
		t.Fatalf("successful user-local install was reported as failed: %s", stages)
	}
}
