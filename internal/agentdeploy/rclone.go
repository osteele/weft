package agentdeploy

import (
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/ssh"
)

const rcloneConfigPath = "~/.config/rclone/rclone.conf"

// stdinRunner runs a remote command with data piped to its stdin. Injectable
// for tests (mirrors dataloc.hostStdinCommandRunner).
var stdinRunner = ssh.RunWithStdin

// convergeRcloneScript converges ~/.config/rclone/rclone.conf so its [r2]
// section matches the desired section piped on stdin, preserving every other
// remote in the file byte-for-byte. The desired section travels on stdin and
// reaches awk through the environment, never through argv. The merged file is
// written to a same-directory temp file (mode 0600 via umask) and renamed
// over the original only when it differs; a matching [r2] section leaves the
// content untouched but still tightens the file to mode 0600. POSIX sh, awk, and cmp only: inventory hosts include macOS
// (bash 3.2) and Linux.
const convergeRcloneScript = `set -eu
umask 077
dir="$HOME/.config/rclone"
mkdir -p "$dir"
f="$dir/rclone.conf"
new="$dir/.rclone.conf.weft.$$"
trap 'rm -f "$new"' EXIT INT TERM
section=$(cat)
[ -n "$section" ] || { echo "empty rclone [r2] section" >&2; exit 1; }
export WEFT_R2_SECTION="$section"
if [ -f "$f" ]; then
	awk '
		BEGIN { n = split(ENVIRON["WEFT_R2_SECTION"], sec, "\n"); while (n > 0 && sec[n] == "") n-- }
		/^\[r2\]$/ { ins = 1; if (!done) { for (i = 1; i <= n; i++) print sec[i]; done = 1 } next }
		ins && /^\[/ { ins = 0; print "" }
		!ins { print; last = $0 }
		END { if (!done) { if (NR > 0 && last != "") print ""; for (i = 1; i <= n; i++) print sec[i] } }
	' "$f" > "$new"
	if cmp -s "$f" "$new"; then chmod 600 "$f"; exit 0; fi
else
	awk '
		BEGIN { n = split(ENVIRON["WEFT_R2_SECTION"], sec, "\n"); while (n > 0 && sec[n] == "") n-- }
		END { for (i = 1; i <= n; i++) print sec[i] }
	' /dev/null > "$new"
fi
chmod 600 "$new"
mv -f "$new" "$f"
`

// EnsureRcloneConfig converges the host's rclone config on the [r2] section
// built from the inventory credentials: the [r2.inventory] key when one is
// configured (a half-configured pair is an error, never a silent fallback),
// otherwise the launcher's key. An existing [r2] section that differs is
// replaced in place; a matching one leaves the file untouched. An SSH failure
// is an error, never "already configured".
func EnsureRcloneConfig(host string, r2Cfg cloud.R2Config) error {
	accessKeyID, secretAccessKey, err := r2Cfg.InventoryCredentials()
	if err != nil {
		return err
	}
	section := cloud.GenerateRcloneConfig(r2Cfg.AccountID, accessKeyID, secretAccessKey)
	if _, stderr, err := stdinRunner(host, convergeRcloneScript, section); err != nil {
		if s := strings.TrimSpace(stderr); s != "" {
			return fmt.Errorf("converge rclone config on %s: %s", host, s)
		}
		return fmt.Errorf("converge rclone config on %s: %w", host, err)
	}
	return nil
}
