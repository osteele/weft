package agentdeploy

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secrets"
)

// loadRepoEnvVars reads WEFT_* environment variables from .envrc or .env in
// the given directory. Only simple `export KEY=VALUE` and `KEY=VALUE` lines
// are parsed; shell expansions and conditionals are ignored.
func loadRepoEnvVars(root string) (map[string]string, error) {
	vars, err := parseEnvFile(filepath.Join(root, ".envrc"))
	if err != nil {
		return nil, err
	}
	if len(vars) == 0 {
		return parseEnvFile(filepath.Join(root, ".env"))
	}
	return vars, nil
}

// loadConfigEnvVars reads WEFT_* variables from fly-builder.env in the weft
// config directory ($XDG_CONFIG_HOME/weft or ~/.config/weft), parsed with the
// same rules as parseEnvFile. It is the install-location-independent
// counterpart to loadRepoEnvVars: installs from a jj workspace and the daemon
// have no repo .envrc beside them, so builder configuration that lives only
// there would otherwise be invisible to exactly those processes.
//
// A value stored as a secret:NAME reference (what `weft secret migrate`
// writes over plaintext credentials) resolves through the secret store. A
// reference the store cannot serve is returned as an error, rather than
// replaced by a different builder credential or passed through literally.
func loadConfigEnvVars() (map[string]string, error) {
	dir := config.ConfigDirFromEnv()
	if dir == "" {
		return nil, nil
	}
	lines, err := ParseEnvFileLines(filepath.Join(dir, "fly-builder.env"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read fly-builder.env: %w", err)
	}
	vars := make(map[string]string, len(lines))
	for _, line := range lines {
		if !strings.HasPrefix(line.Key, "WEFT_") {
			continue
		}
		if secrets.IsRef(line.Value) {
			resolved, err := secrets.ResolveRef(line.Value)
			if err != nil {
				return nil, fmt.Errorf("fly-builder.env %s: %w", line.Key, err)
			}
			line.Value = resolved
		}
		vars[line.Key] = line.Value
	}
	return vars, nil
}

// EnvLine is one KEY=VALUE assignment parsed from an env file, in file order.
type EnvLine struct {
	Key   string
	Value string
}

// ParseEnvFileLines parses path with the env-file rules shared by the repo
// .envrc/.env loader and fly-builder.env: blank lines and comments are
// skipped, an optional `export ` prefix is stripped, values may be single- or
// double-quoted, and everything else must be KEY=VALUE. Comments and
// non-assignment lines are not returned; callers that rewrite a file (the
// secret migration) match assignments by key and leave every other line
// untouched, so the original bytes around them survive.
//
// The file is optional: a missing file returns no lines and no error, which
// is the common case.
func ParseEnvFileLines(path string) ([]EnvLine, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	var lines []EnvLine
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		line = strings.TrimPrefix(line, "export ")
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		key := strings.TrimSpace(line[:eq])
		if key == "" {
			continue
		}
		val := line[eq+1:]
		// Strip surrounding quotes
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		lines = append(lines, EnvLine{Key: key, Value: val})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return lines, nil
}

func parseEnvFile(path string) (map[string]string, error) {
	lines, err := ParseEnvFileLines(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	vars := make(map[string]string, len(lines))
	for _, line := range lines {
		if !strings.HasPrefix(line.Key, "WEFT_") {
			continue
		}
		value, err := secrets.ResolveRef(line.Value)
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", path, line.Key, err)
		}
		vars[line.Key] = value
	}
	return vars, nil
}

// mergeEnvVars returns os.Environ() with the given vars added. Existing
// environment variables take precedence (so direnv still wins when active).
func mergeEnvVars(extra map[string]string) []string {
	env := os.Environ()
	existing := make(map[string]bool, len(env))
	for _, e := range env {
		if eq := strings.IndexByte(e, '='); eq > 0 {
			existing[e[:eq]] = true
		}
	}
	for k, v := range extra {
		if !existing[k] {
			env = append(env, k+"="+v)
		}
	}
	return env
}
