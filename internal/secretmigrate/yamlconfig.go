package secretmigrate

import (
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/secrets"
	"gopkg.in/yaml.v3"
)

// This file gives the migration the same line-oriented, verify-before-write
// treatment for the legacy YAML config that rewriteConfigTOML provides for
// TOML. Comments, unrelated keys, and formatting survive byte-for-byte; the
// edited file is re-parsed and compared against the original before anything
// is written, and an unexpected value fails the migration visibly instead of
// being corrupted.

// loadYAMLDocument parses path's bytes into a document node. A missing file
// is reported through os.IsNotExist by the caller.
func loadYAMLDocument(data []byte, display string) (*yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", display, err)
	}
	return &doc, nil
}

// yamlRootMapping returns the root mapping of a document, or nil when the
// document is empty or not a mapping.
func yamlRootMapping(doc *yaml.Node) *yaml.Node {
	if doc == nil || doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil
	}
	return root
}

// findYAMLValue walks root along path and returns the value node of the last
// key, or nil when any step is missing. Alias nodes are returned as-is; the
// rewrite path refuses them.
func findYAMLValue(root *yaml.Node, path []string) *yaml.Node {
	node := root
	for _, key := range path {
		if node == nil || node.Kind != yaml.MappingNode {
			return nil
		}
		found := false
		for i := 0; i+1 < len(node.Content); i += 2 {
			k, v := node.Content[i], node.Content[i+1]
			if k.Value == key {
				node = v
				found = true
				break
			}
		}
		if !found {
			return nil
		}
	}
	return node
}

// yamlScalarString returns the decoded string of a single-line plain or
// quoted scalar. It reports false for anything that cannot be rewritten in
// place with confidence: multi-line styles, aliases, non-string tags.
func yamlScalarString(node *yaml.Node) (string, bool) {
	if node == nil || node.Kind != yaml.ScalarNode || node.Alias != nil {
		return "", false
	}
	switch node.Style {
	case 0, yaml.SingleQuotedStyle, yaml.DoubleQuotedStyle:
	default:
		// Literal/folded block styles and tagged styles are not rewritten.
		return "", false
	}
	if node.Tag != "!!str" || strings.ContainsAny(node.Value, "\n") {
		return "", false
	}
	return node.Value, true
}

// yamlScalarSuffix returns the part of the value's original line that follows
// the scalar (typically a comment plus surrounding spacing), so it survives
// the rewrite. The result is verified by re-parsing before the file is
// written, so a mis-detected suffix fails the rewrite instead of corrupting
// the line.
func yamlScalarSuffix(line string, node *yaml.Node) (string, error) {
	col := node.Column - 1
	if col < 0 || col > len(line) {
		return "", fmt.Errorf("value column %d outside its line", node.Column)
	}
	rest := line[col:]
	switch node.Style {
	case yaml.DoubleQuotedStyle:
		if !strings.HasPrefix(rest, `"`) {
			return "", fmt.Errorf("value does not start with its quote")
		}
		for i := 1; i < len(rest); i++ {
			if rest[i] == '\\' {
				i++
				continue
			}
			if rest[i] == '"' {
				return rest[i+1:], nil
			}
		}
		return "", fmt.Errorf("unterminated double-quoted value")
	case yaml.SingleQuotedStyle:
		if !strings.HasPrefix(rest, `'`) {
			return "", fmt.Errorf("value does not start with its quote")
		}
		for i := 1; i < len(rest); i++ {
			if rest[i] == '\'' {
				if i+1 < len(rest) && rest[i+1] == '\'' {
					i++
					continue
				}
				return rest[i+1:], nil
			}
		}
		return "", fmt.Errorf("unterminated single-quoted value")
	default:
		// Plain scalar: YAML ends it at the first " #" comment introducer.
		if idx := strings.Index(rest, " #"); idx >= 0 {
			return rest[idx:], nil
		}
		return "", nil
	}
}

// rewriteConfigYAML replaces plaintext credential values in the legacy YAML
// config with secret:NAME references, preserving comments, unrelated keys,
// and the file mode.
func rewriteConfigYAML(path string, items []PlannedItem, original []byte, report *Report) {
	result := ItemResult{Source: "config.yaml credential fields", Action: "rewrite-config", Outcome: "ok"}
	if err := rewriteConfigYAMLValue(path, items, original); err != nil {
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

func rewriteConfigYAMLValue(path string, items []PlannedItem, baseline []byte) error {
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
	doc, err := loadYAMLDocument(original, displayPath(path))
	if err != nil {
		return err
	}

	lines := strings.Split(string(original), "\n")
	edited := make([]string, len(lines))
	copy(edited, lines)
	type edit struct {
		line int
		text string
	}
	var edits []edit
	seen := map[string]bool{}
	for _, item := range items {
		label := strings.TrimPrefix(item.Source, "config.yaml ")
		if !isKnownCredentialField(label) {
			return fmt.Errorf("unknown credential field %q", label)
		}
		node := findYAMLValue(yamlRootMapping(doc), splitFieldPath(label))
		if node == nil {
			return fmt.Errorf("could not locate %s in %s; file changed since inventory", label, displayPath(path))
		}
		value, ok := yamlScalarString(node)
		if !ok {
			return fmt.Errorf("%s: value is not a single-line string; migrate it by hand", label)
		}
		if value != item.Value {
			return fmt.Errorf("%s changed since the value was inventoried", label)
		}
		lineIdx := node.Line - 1
		if lineIdx < 0 || lineIdx >= len(edited) {
			return fmt.Errorf("%s: value line outside the file", label)
		}
		suffix, err := yamlScalarSuffix(edited[lineIdx], node)
		if err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		col := node.Column - 1
		if col > len(edited[lineIdx]) {
			return fmt.Errorf("%s: value column outside its line", label)
		}
		ref := strconv.Quote(secrets.RefPrefix + item.SecretName)
		edits = append(edits, edit{line: lineIdx, text: edited[lineIdx][:col] + ref + suffix})
		seen[label] = true
	}
	if len(seen) < len(items) {
		return fmt.Errorf("duplicate migration targets in %s", displayPath(path))
	}
	for _, e := range edits {
		edited[e.line] = e.text
	}

	output := strings.Join(edited, "\n")
	var before, after map[string]any
	if err := yaml.Unmarshal(original, &before); err != nil {
		return fmt.Errorf("parse %s: %w", displayPath(path), err)
	}
	if err := yaml.Unmarshal([]byte(output), &after); err != nil {
		return fmt.Errorf("re-parse edited %s: %w", displayPath(path), err)
	}
	if err := verifyYAMLEdit(before, after, items); err != nil {
		return fmt.Errorf("verify edited %s: %w", displayPath(path), err)
	}
	if err := replaceOwnedFile(path, []byte(output), mode); err != nil {
		return fmt.Errorf("write %s: %w", displayPath(path), err)
	}
	return nil
}

// verifyYAMLEdit checks the edited document: every migrated field holds its
// secret: reference, and every other value is unchanged.
func verifyYAMLEdit(before, after map[string]any, items []PlannedItem) error {
	refs := map[string]string{}
	for _, item := range items {
		refs[strings.TrimPrefix(item.Source, "config.yaml ")] = secrets.RefPrefix + item.SecretName
	}
	return compareYAMLMaps("", before, after, refs)
}

func compareYAMLMaps(prefix string, before, after map[string]any, refs map[string]string) error {
	keys := make([]string, 0, len(before))
	for key := range before {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		bv := before[key]
		av, ok := after[key]
		if !ok {
			return fmt.Errorf("%s disappeared during the edit", path)
		}
		if want, migrated := refs[path]; migrated {
			if s, isStr := av.(string); !isStr || s != want {
				return fmt.Errorf("%s does not hold its secret: reference after edit", path)
			}
			continue
		}
		bm, bOK := bv.(map[string]any)
		am, aOK := av.(map[string]any)
		switch {
		case bOK && aOK:
			if err := compareYAMLMaps(path, bm, am, refs); err != nil {
				return err
			}
		case bOK != aOK:
			return fmt.Errorf("%s changed type during the edit", path)
		default:
			if !reflect.DeepEqual(bv, av) {
				return fmt.Errorf("%s changed during the edit", path)
			}
		}
	}
	for key := range after {
		if _, ok := before[key]; !ok {
			path := key
			if prefix != "" {
				path = prefix + "." + key
			}
			return fmt.Errorf("%s appeared during the edit", path)
		}
	}
	return nil
}

// yamlConfigLookup returns a treeValue-style lookup over a parsed YAML
// document: the string value at a dotted path, or "" when absent or not a
// single-line string scalar.
func yamlConfigLookup(doc *yaml.Node) func([]string) string {
	return func(path []string) string {
		value, ok := yamlScalarString(findYAMLValue(yamlRootMapping(doc), path))
		if !ok {
			return ""
		}
		return value
	}
}
