package secretmigrate

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/vastai"
	toml "github.com/pelletier/go-toml"
	"gopkg.in/yaml.v3"
)

// vastKeySource tags the weft-owned Vast.ai key file in item Source fields so
// the rewrite phase knows it is removed rather than edited.
const vastKeySource = "vastai key file"

// credentialField names one config.toml credential location.
type credentialField struct {
	path []string
	// label is the dotted field path shown in output, e.g.
	// "r2.rental.access_key_id".
	label string
	// aliases are existing secret names checked for an equal value before a
	// new name is stored, so a credential already in the store under a
	// conventional name is referenced instead of duplicated.
	aliases []string
}

// configCredentialFields lists the config.toml paths that may hold plaintext
// credentials, in the order they are inventoried. account_id and bucket are
// deliberately absent: they are not credentials.
var configCredentialFields = []credentialField{
	{[]string{"r2", "access_key_id"}, "r2.access_key_id", nil},
	{[]string{"r2", "secret_access_key"}, "r2.secret_access_key", nil},
	{[]string{"r2", "rental", "access_key_id"}, "r2.rental.access_key_id", nil},
	{[]string{"r2", "rental", "secret_access_key"}, "r2.rental.secret_access_key", nil},
	{[]string{"r2", "inventory", "access_key_id"}, "r2.inventory.access_key_id", nil},
	{[]string{"r2", "inventory", "secret_access_key"}, "r2.inventory.secret_access_key", nil},
	{[]string{"vastai", "r2", "access_key_id"}, "vastai.r2.access_key_id", nil},
	{[]string{"vastai", "r2", "secret_access_key"}, "vastai.r2.secret_access_key", nil},
	{[]string{"vastai", "r2", "rental", "access_key_id"}, "vastai.r2.rental.access_key_id", nil},
	{[]string{"vastai", "r2", "rental", "secret_access_key"}, "vastai.r2.rental.secret_access_key", nil},
	{[]string{"vastai", "r2", "inventory", "access_key_id"}, "vastai.r2.inventory.access_key_id", nil},
	{[]string{"vastai", "r2", "inventory", "secret_access_key"}, "vastai.r2.inventory.secret_access_key", nil},
	{[]string{"edge", "inbound", "access_key_id"}, "edge.inbound.access_key_id", nil},
	{[]string{"edge", "inbound", "secret_access_key"}, "edge.inbound.secret_access_key", nil},
	{[]string{"edge", "view", "access_key_id"}, "edge.view.access_key_id", nil},
	{[]string{"edge", "view", "secret_access_key"}, "edge.view.secret_access_key", nil},
	{[]string{"llm", "api_key"}, "llm.api_key", []string{"openrouter_api_key"}},
}

// legacyConfigCredentialKeys are the KEY=VALUE keys of ~/.config/weft/config
// that weft code reads as credentials. Each maps to the lowercase store name
// of the same spelling, which keeps the already-conventional
// openrouter_api_key name stable.
var legacyConfigCredentialKeys = []string{
	"ANTHROPIC_API_KEY",
	"OPENROUTER_API_KEY",
	"CLAUDE_OPENROUTER_API_KEY",
	"CLAUDEM_OPENROUTER_API_KEY",
	"TYPESAFE_API_KEY",
	"SLACK_WEBHOOK",
}

func secretNameForField(label string) string {
	return strings.Map(func(r rune) rune {
		if r == '.' || r == '_' {
			return '-'
		}
		return r
	}, label)
}

// isKnownCredentialField reports whether label names one of the config
// credential fields this migration tracks.
func isKnownCredentialField(label string) bool {
	for _, field := range configCredentialFields {
		if field.label == label {
			return true
		}
	}
	return false
}

func configPath() string {
	return config.ConfigPath()
}

// yamlConfigPath returns the legacy YAML config file. Load reads it when the
// TOML config is absent, so its credentials are migration sources too.
func yamlConfigPath() string {
	return config.LegacyConfigPath()
}

func configDir() string {
	return config.ConfigDirFromEnv()
}

func externalVastKeyPaths() []string {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil
	}
	return []string{
		filepath.Join(home, ".config", "vastai", "vast_api_key"),
		filepath.Join(home, ".vast_api_key"),
	}
}

func homeDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return home
}

// inventory parses every supported location and returns the plaintext
// credentials found. Missing files are not errors; unparseable ones are.
func inventory(opts Options) ([]Item, []string, error) {
	var items []Item
	var notes []string

	configItems, err := inventoryConfigTOML(opts)
	if err != nil {
		return nil, notes, err
	}
	items = append(items, configItems...)

	// The legacy YAML config is an active format whenever no config.toml
	// exists, and a plaintext leftover when both exist: either way its
	// credentials are inventoried, and contradictory values across the two
	// files are refused like any other source collision.
	yamlItems, err := inventoryConfigYAML(opts)
	if err != nil {
		return nil, notes, err
	}
	items = append(items, yamlItems...)

	legacyItems, err := inventoryLegacyConfig(opts.LegacyConfigPath)
	if err != nil {
		return nil, notes, err
	}
	items = append(items, legacyItems...)

	builderItems, err := inventoryBuilderEnv(opts.BuilderEnvPath)
	if err != nil {
		return nil, notes, err
	}
	items = append(items, builderItems...)

	vastItem, err := inventoryVastKeyFile(opts.VastKeyPath, vastKeySource, false)
	if err != nil {
		return nil, notes, err
	}
	if vastItem != nil {
		items = append(items, *vastItem)
	}

	// External third-party key files. They are imported only when no
	// weft-owned source claimed the launcher key name, and they are never
	// rewritten or removed.
	claimed := false
	for _, item := range items {
		if item.SecretName == vastai.VastLauncherKeySecret && !item.External {
			claimed = true
		}
	}
	for _, path := range opts.ExternalVastKeyPaths {
		if path == "" {
			continue
		}
		external, err := inventoryVastKeyFile(path, "external: "+displayPath(path), true)
		if err != nil {
			return items, notes, err
		}
		if external == nil {
			continue
		}
		external.Note = "owned by the vastai CLI; weft imports the value but never rewrites or removes the file"
		if claimed {
			current, err := readVastKeyFile(opts.VastKeyPath)
			switch {
			case err == nil && strings.TrimSpace(current) == external.Value:
				notes = append(notes, fmt.Sprintf("%s holds the same value as the weft-owned launcher key source; left in place (owned by the vastai CLI)", displayPath(path)))
			case err == nil:
				notes = append(notes, fmt.Sprintf("%s holds a different Vast.ai key than the weft-owned source; left in place (owned by the vastai CLI) — decide which key is current", displayPath(path)))
			default:
				notes = append(notes, fmt.Sprintf("%s holds a Vast.ai key import candidate but the weft-owned source could not be compared: %v", displayPath(path), err))
			}
			continue
		}
		items = append(items, *external)
	}

	return items, notes, nil
}

func inventoryConfigTOML(opts Options) ([]Item, error) {
	if opts.ConfigPath == "" {
		return nil, nil
	}
	data, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", displayPath(opts.ConfigPath), err)
	}
	tree, err := toml.LoadBytes(data)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", displayPath(opts.ConfigPath), err)
	}
	var items []Item
	for _, field := range configCredentialFields {
		value := treeValue(tree, field.path)
		if value == "" || secrets.IsRef(value) {
			continue
		}
		items = append(items, Item{
			Source:     fmt.Sprintf("config.toml %s", field.label),
			SecretName: secretNameForField(field.label),
			Value:      value,
			aliases:    field.aliases,
		})
	}
	return items, nil
}

func treeValue(tree *toml.Tree, path []string) string {
	value := tree.GetPath(path)
	if value == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprintf("%v", value))
}

// inventoryConfigYAML inventories the legacy YAML config's credential
// fields. Unsupported non-null credential shapes refuse migration before any
// store writes so no plaintext field is silently left behind.
func inventoryConfigYAML(opts Options) ([]Item, error) {
	if opts.YAMLConfigPath == "" {
		return nil, nil
	}
	data, err := os.ReadFile(opts.YAMLConfigPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", displayPath(opts.YAMLConfigPath), err)
	}
	doc, err := loadYAMLDocument(data, displayPath(opts.YAMLConfigPath))
	if err != nil {
		return nil, err
	}
	var items []Item
	for _, field := range configCredentialFields {
		node := findYAMLValue(yamlRootMapping(doc), field.path)
		if node == nil || (node.Kind == yaml.ScalarNode && node.Tag == "!!null") {
			continue
		}
		value, ok := yamlScalarString(node)
		if !ok {
			return nil, fmt.Errorf("config.yaml %s is not a supported single-line credential string; migrate it manually", field.label)
		}
		if value == "" || secrets.IsRef(value) {
			continue
		}
		items = append(items, Item{
			Source:     fmt.Sprintf("config.yaml %s", field.label),
			SecretName: secretNameForField(field.label),
			Value:      value,
			aliases:    field.aliases,
		})
	}
	return items, nil
}

// inventoryLegacyConfig parses ~/.config/weft/config with the same convention
// its readers use: a line beginning with "KEY=" carries KEY's value to the
// end of the line. Comments and unknown keys are left untouched.
func inventoryLegacyConfig(path string) ([]Item, error) {
	lines, _, err := readLines(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	var items []Item
	for _, line := range lines {
		for _, key := range legacyConfigCredentialKeys {
			prefix := key + "="
			if !strings.HasPrefix(line, prefix) {
				continue
			}
			value := strings.TrimSpace(strings.TrimPrefix(line, prefix))
			if value == "" || secrets.IsRef(value) {
				continue
			}
			items = append(items, Item{
				Source:     fmt.Sprintf("%s %s", displayPath(path), key),
				SecretName: strings.ToLower(key),
				Value:      value,
			})
		}
	}
	return items, nil
}

// inventoryBuilderEnv parses fly-builder.env with the same env-file rules the
// loader uses. Only keys that look like credentials are inventoried; the file
// also carries non-secret builder configuration that must stay put.
func inventoryBuilderEnv(path string) ([]Item, error) {
	if path == "" {
		return nil, nil
	}
	lines, err := agentdeploy.ParseEnvFileLines(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	var items []Item
	for _, line := range lines {
		if !secrets.LooksSecretKey(line.Key) || line.Value == "" || secrets.IsRef(line.Value) {
			continue
		}
		note := ""
		if !strings.HasPrefix(line.Key, "WEFT_") {
			note = "not read by weft's env-file parser (only WEFT_* keys are consumed); stored so the plaintext can be removed"
		}
		items = append(items, Item{
			Source:     fmt.Sprintf("%s %s", displayPath(path), line.Key),
			SecretName: strings.ToLower(line.Key),
			Value:      line.Value,
			Note:       note,
		})
	}
	return items, nil
}

// inventoryVastKeyFile reads a single-value Vast.ai key file (the vastai CLI
// file format: the whole trimmed file is the key).
func inventoryVastKeyFile(path, source string, external bool) (*Item, error) {
	if path == "" {
		return nil, nil
	}
	value, err := readVastKeyFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	if value == "" {
		return nil, nil
	}
	return &Item{
		Source:     source,
		SecretName: vastai.VastLauncherKeySecret,
		Value:      value,
		External:   external,
	}, nil
}

func readVastKeyFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// rewriteConfigTOML replaces plaintext credential values with secret:NAME
// references. The edit is line-oriented so unrelated settings, comments, and
// formatting survive byte-for-byte, and it is verified by re-parsing: the
// edited file must show the expected reference in every migrated field and an
// equal value everywhere else, or nothing is written.
func rewriteConfigTOML(path string, items []PlannedItem, original []byte, report *Report) {
	result := ItemResult{Source: "config.toml credential fields", Action: "rewrite-config", Outcome: "ok"}
	if err := rewriteConfigTOMLValue(path, items, original); err != nil {
		result.Outcome = "failed"
		result.Err = err.Error()
	} else {
		result.Detail = fmt.Sprintf("replaced %d plaintext field(s) with secret: references", len(items))
		for _, p := range items {
			result.SecretName = joinNames(result.SecretName, p.SecretName)
		}
	}
	report.Items = append(report.Items, result)
}

func rewriteConfigTOMLValue(path string, items []PlannedItem, baseline []byte) error {
	if err := unchangedSource(path, baseline); err != nil {
		return err
	}
	original, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", displayPath(path), err)
	}
	mode := info.Mode().Perm()
	before, err := toml.LoadBytes(original)
	if err != nil {
		return fmt.Errorf("parse %s: %w", displayPath(path), err)
	}

	// Group the planned rewrites by the table they live in, and verify each
	// field still holds exactly the value that was inventoried: a file that
	// changed between planning and rewrite must fail visibly instead of
	// replacing a newer credential with a reference to the old one.
	type target struct {
		label string
		key   string
		name  string
		value string
	}
	byTable := map[string][]target{}
	for _, item := range items {
		label := strings.TrimPrefix(item.Source, "config.toml ")
		table, key := splitFieldLabel(label)
		if table == nil {
			return fmt.Errorf("unknown credential field %q", label)
		}
		current := treeValue(before, append(append([]string{}, table...), key))
		if current != item.Value {
			return fmt.Errorf("%s changed since the value was inventoried", label)
		}
		joined := strings.Join(table, ".")
		byTable[joined] = append(byTable[joined], target{
			label: label,
			key:   key,
			name:  item.SecretName,
			value: item.Value,
		})
	}

	lines := strings.Split(string(original), "\n")
	edited := make([]string, len(lines))
	copy(edited, lines)
	total := 0
	for _, group := range byTable {
		total += len(group)
	}
	seen := map[string]bool{}
	currentTable := ""
	for i, line := range edited {
		header := tomlTableLabel(line)
		if header != nil {
			currentTable = *header
			continue
		}
		targets, ok := byTable[currentTable]
		if !ok {
			continue
		}
		for _, t := range targets {
			next, replaced, err := replaceTOMLStringValue(line, t.key, secrets.RefPrefix+t.name)
			if err != nil {
				return fmt.Errorf("%s: %w", t.label, err)
			}
			if replaced {
				edited[i] = next
				seen[t.label] = true
			}
		}
	}
	if len(seen) < total {
		var missing []string
		for table, group := range byTable {
			for _, t := range group {
				if !seen[t.label] {
					missing = append(missing, table+"."+t.key)
				}
			}
		}
		sort.Strings(missing)
		return fmt.Errorf("could not locate %v in %s; file changed since inventory", missing, displayPath(path))
	}

	output := strings.Join(edited, "\n")
	after, err := toml.LoadBytes([]byte(output))
	if err != nil {
		return fmt.Errorf("re-parse edited %s: %w", displayPath(path), err)
	}
	if err := verifyConfigEdit(before, after, seen); err != nil {
		return fmt.Errorf("verify edited %s: %w", displayPath(path), err)
	}
	if err := replaceOwnedFile(path, []byte(output), mode); err != nil {
		return fmt.Errorf("write %s: %w", displayPath(path), err)
	}
	return nil
}

// splitFieldLabel splits "r2.rental.access_key_id" into its table path and
// key, and reports whether it names a known credential field.
func splitFieldLabel(label string) ([]string, string) {
	for _, field := range configCredentialFields {
		if field.label == label {
			parts := strings.Split(label, ".")
			return parts[:len(parts)-1], parts[len(parts)-1]
		}
	}
	return nil, ""
}

// tomlTableLabel returns the dotted table name for a "[table]" header line,
// or nil when the line is not a table header this migration tracks.
func tomlTableLabel(line string) *string {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "[") {
		return nil
	}
	if strings.HasPrefix(trimmed, "[[") {
		// Array tables are never migration targets; anything inside one must
		// not be edited.
		return strPtr("\x00array-table")
	}
	end := strings.Index(trimmed, "]")
	if end < 0 {
		return strPtr("\x00malformed")
	}
	name := strings.TrimSpace(trimmed[1:end])
	if name == "" || strings.ContainsAny(name, "\"'") {
		// Quoted or empty table names are not migration targets.
		return strPtr("\x00unsupported")
	}
	parts := strings.Split(name, ".")
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return strPtr("\x00malformed")
		}
	}
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		clean = append(clean, strings.TrimSpace(part))
	}
	joined := strings.Join(clean, ".")
	return strPtr(joined)
}

func strPtr(s string) *string { return &s }

// replaceTOMLStringValue rewrites one `key = "value"` line to
// `key = "secret:name"`, preserving indentation, the key spelling, and the
// line's trailing text after the closing string token (spacing and inline
// comments). It refuses lines whose value is not a single-line string, so a
// multi-line or unexpected value fails the migration visibly instead of being
// corrupted. A '#' inside the quoted value is value text, not a comment
// delimiter, so the closing token is located by scanning the string, and the
// preserved suffix is validated by the re-parse before anything is written.
func replaceTOMLStringValue(line, key, value string) (string, bool, error) {
	trimmed := strings.TrimSpace(line)
	if strings.HasPrefix(trimmed, "#") {
		return line, false, nil
	}
	eq := strings.Index(trimmed, "=")
	if eq < 0 {
		return line, false, nil
	}
	name := strings.TrimSpace(trimmed[:eq])
	if name != key {
		return line, false, nil
	}
	indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
	// The value starts in the original line after the "=" and the whitespace
	// separating them; everything from there on is scanned in place so the
	// spacing and comment after the closing token survive byte-for-byte.
	afterEq := trimmed[eq+1:]
	lead := len(afterEq) - len(strings.TrimLeft(afterEq, " \t"))
	valueStart := len(indent) + eq + 1 + lead
	if valueStart >= len(line) {
		return line, false, fmt.Errorf("key %s has no value", key)
	}
	rhs := line[valueStart:]
	if strings.HasPrefix(rhs, `"""`) || strings.HasPrefix(rhs, "'''") {
		return line, false, fmt.Errorf("key %s uses a multi-line string; migrate it by hand", key)
	}
	if rhs[0] != '"' && rhs[0] != '\'' {
		return line, false, fmt.Errorf("key %s is not a string", key)
	}
	end, ok := tomlSingleLineStringEnd(rhs)
	if !ok {
		return line, false, fmt.Errorf("key %s does not hold a single-line string; migrate it by hand", key)
	}
	return indent + key + " = " + strconv.Quote(value) + rhs[end+1:], true, nil
}

// tomlSingleLineStringEnd returns the index within s of the closing quote of
// the single-line TOML string starting at s[0], mirroring yamlScalarSuffix's
// scanner: basic strings (double-quoted) honor backslash escapes, literal
// strings (single-quoted) have none. ok is false for an unterminated value.
func tomlSingleLineStringEnd(s string) (int, bool) {
	quote := s[0]
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if quote == '"' {
				i++ // the escaped character cannot close the string
			}
		case quote:
			return i, true
		}
	}
	return 0, false
}

// verifyConfigEdit checks the edited tree: every migrated field holds its
// reference, and every other value equals the original.
func verifyConfigEdit(before, after *toml.Tree, migrated map[string]bool) error {
	return compareTrees("", before, after, migrated)
}

func compareTrees(prefix string, before, after *toml.Tree, migrated map[string]bool) error {
	for _, key := range before.Keys() {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		b := before.Get(key)
		a := after.Get(key)
		if migrated[path] {
			ref, ok := a.(string)
			if !ok || !secrets.IsRef(ref) {
				return fmt.Errorf("%s does not hold a secret: reference after edit", path)
			}
			continue
		}
		bTree, bOK := b.(*toml.Tree)
		aTree, aOK := a.(*toml.Tree)
		switch {
		case bOK && aOK:
			if err := compareTrees(path, bTree, aTree, migrated); err != nil {
				return err
			}
		case bOK != aOK:
			return fmt.Errorf("%s changed type during the edit", path)
		default:
			if !reflect.DeepEqual(b, a) {
				return fmt.Errorf("%s changed during the edit", path)
			}
		}
	}
	// A key that only exists after the edit is an accidental addition.
	for _, key := range after.Keys() {
		if before.Get(key) == nil {
			path := key
			if prefix != "" {
				path = prefix + "." + key
			}
			if migrated[path] {
				continue
			}
			return fmt.Errorf("%s appeared during the edit", path)
		}
	}
	return nil
}

// rewriteEnvFiles rewrites line-oriented credential files
// (~/.config/weft/config, fly-builder.env): the migrated KEY= lines point at
// secret:NAME; every other line, including comments, is preserved verbatim.
func rewriteEnvFiles(items []PlannedItem, originals map[string][]byte, report *Report) {
	byPath := map[string][]PlannedItem{}
	var order []string
	for _, item := range items {
		path := sourcePath(item.Source)
		if _, seen := byPath[path]; !seen {
			order = append(order, path)
		}
		byPath[path] = append(byPath[path], item)
	}
	for _, path := range order {
		group := byPath[path]
		result := ItemResult{Source: displayPath(path), Action: "rewrite-env-file", Outcome: "ok"}
		if err := rewriteEnvFile(path, group, originals[path]); err != nil {
			result.Outcome = "failed"
			result.Err = err.Error()
		} else {
			result.Detail = fmt.Sprintf("replaced %d plaintext line(s) with secret: references", len(group))
			for _, p := range group {
				result.SecretName = joinNames(result.SecretName, p.SecretName)
			}
		}
		report.Items = append(report.Items, result)
	}
}

func rewriteEnvFile(path string, items []PlannedItem, baseline []byte) error {
	if err := unchangedSource(path, baseline); err != nil {
		return err
	}
	raw, exists, err := readLines(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", displayPath(path), err)
	}
	if !exists {
		return fmt.Errorf("%s no longer exists; file changed since inventory", displayPath(path))
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", displayPath(path), err)
	}
	mode := info.Mode().Perm()
	replaced := 0
	for i, line := range raw {
		for _, item := range items {
			key := envSourceKey(item.Source)
			if key == "" {
				continue
			}
			// The line must still hold exactly the inventoried value: a file
			// that changed between planning and rewrite fails visibly
			// instead of pointing the reference at a stale credential.
			if current, ok := envLineValue(line, key); ok && current != item.Value {
				return fmt.Errorf("%s changed since the value was inventoried", envSourceKey(item.Source))
			}
			if next, ok := replaceEnvLineValue(line, key, item.SecretName); ok {
				raw[i] = next
				replaced++
			}
		}
	}
	if replaced < len(items) {
		return fmt.Errorf("only %d of %d migrated keys found in %s; file changed since inventory",
			replaced, len(items), displayPath(path))
	}
	if err := replaceOwnedFile(path, []byte(strings.Join(raw, "\n")+"\n"), mode); err != nil {
		return fmt.Errorf("write %s: %w", displayPath(path), err)
	}
	return nil
}

// envLineValue extracts the value a line assigns to key, with the same
// matching and quoting rules replaceEnvLineValue and the env-file loader
// use. ok is false when the line does not assign key.
func envLineValue(line, key string) (string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	trimmed = strings.TrimPrefix(trimmed, "export ")
	if !strings.HasPrefix(trimmed, key+"=") {
		return "", false
	}
	val := strings.TrimPrefix(trimmed, key+"=")
	if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
		val = val[1 : len(val)-1]
	}
	return val, true
}

// replaceEnvLineValue rewrites one KEY=VALUE line to KEY=secret:name,
// preserving any leading indentation and export prefix. It reports false when
// the line does not assign key.
func replaceEnvLineValue(line, key, secretName string) (string, bool) {
	trimmed := strings.TrimLeft(line, " \t")
	indent := line[:len(line)-len(trimmed)]
	export := ""
	if strings.HasPrefix(trimmed, "export ") {
		export = "export "
		trimmed = strings.TrimPrefix(trimmed, "export ")
	}
	if !strings.HasPrefix(trimmed, key+"=") {
		return line, false
	}
	return indent + export + key + "=" + secrets.RefPrefix + secretName, true
}

// sourcePath extracts the file path from an item Source of the form
// "<path> <KEY>", expanding the home-directory shorthand displayPath wrote.
func sourcePath(source string) string {
	if idx := strings.LastIndex(source, " "); idx > 0 {
		p := source[:idx]
		if strings.HasPrefix(p, "~/") {
			home := homeDir()
			if home != "" {
				return filepath.Join(home, p[2:])
			}
		}
		return p
	}
	return source
}

// envSourceKey extracts the KEY from an item Source of the form
// "<path> <KEY>".
func envSourceKey(source string) string {
	if idx := strings.LastIndex(source, " "); idx > 0 {
		return source[idx+1:]
	}
	return ""
}

func joinNames(existing, name string) string {
	if existing == "" {
		return name
	}
	return existing + "," + name
}

// readLines returns the file's lines and whether the file exists at all.
func readLines(path string) ([]string, bool, error) {
	if path == "" {
		return nil, false, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	text := strings.TrimSuffix(string(data), "\n")
	if text == "" {
		return nil, true, nil
	}
	return strings.Split(text, "\n"), true, nil
}

// displayPath shortens the home directory prefix so output stays readable
// without printing anything sensitive.
func displayPath(path string) string {
	home := homeDir()
	if home != "" && strings.HasPrefix(path, home+"/") {
		return "~" + path[len(home):]
	}
	return path
}
