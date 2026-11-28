package db

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Job attributes are opaque client key/value metadata supplied at submission
// (`weft run --attr KEY=VALUE`, `weft queue add --attr KEY=VALUE`, or the
// daemon submission path via ops.QueueJobParams). Weft stores, filters, and
// displays attributes and never attaches behaviour to any key — the same
// opacity rule as capability names in docs/decisions/0022.
const (
	// MaxJobAttributes bounds one job's attribute map.
	MaxJobAttributes = 32
	// MaxJobAttributeValueBytes bounds one attribute value in bytes.
	MaxJobAttributeValueBytes = 256
)

// jobAttributeKeyPattern enforces lowercase keys of at most 64 characters:
// one leading lowercase letter, then lowercase letters, digits, underscores,
// dots, or hyphens.
var jobAttributeKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

// ParseJobAttribute splits one `--attr KEY=VALUE` argument into its key and
// value. The argument must contain '='; the value may itself contain '='.
// Missing '=', key, and value violations are returned as errors that name the
// offending argument.
func ParseJobAttribute(spec string) (string, string, error) {
	key, value, ok := strings.Cut(spec, "=")
	if !ok {
		return "", "", fmt.Errorf("--attr %q must use KEY=VALUE", spec)
	}
	if err := ValidateJobAttributeKey(key); err != nil {
		return "", "", fmt.Errorf("--attr %q: %w", spec, err)
	}
	if err := ValidateJobAttributeValue(value); err != nil {
		return "", "", fmt.Errorf("--attr %q: %w", spec, err)
	}
	return key, value, nil
}

// ParseJobAttributeMap parses repeatable `--attr KEY=VALUE` arguments into a
// map, rejecting duplicate keys. Errors name the offending argument.
func ParseJobAttributeMap(specs []string) (map[string]string, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	attributes := make(map[string]string, len(specs))
	for _, spec := range specs {
		key, value, err := ParseJobAttribute(spec)
		if err != nil {
			return nil, err
		}
		if _, exists := attributes[key]; exists {
			return nil, fmt.Errorf("--attr %q: duplicate attribute key %q", spec, key)
		}
		attributes[key] = value
	}
	if err := ValidateJobAttributes(attributes); err != nil {
		return nil, err
	}
	return attributes, nil
}

// ValidateJobAttributeKey reports whether key may be stored as a job
// attribute key.
func ValidateJobAttributeKey(key string) error {
	if !jobAttributeKeyPattern.MatchString(key) {
		return fmt.Errorf("attribute key %q must match %s", key, jobAttributeKeyPattern.String())
	}
	return nil
}

// ValidateJobAttributeValue reports whether value may be stored as a job
// attribute value: 1–256 bytes of UTF-8 with no control characters.
func ValidateJobAttributeValue(value string) error {
	if len(value) == 0 {
		return fmt.Errorf("attribute value must be 1-%d bytes of UTF-8; got an empty value", MaxJobAttributeValueBytes)
	}
	if len(value) > MaxJobAttributeValueBytes {
		return fmt.Errorf("attribute value is %d bytes; the maximum is %d", len(value), MaxJobAttributeValueBytes)
	}
	if !utf8.ValidString(value) {
		return fmt.Errorf("attribute value is not valid UTF-8")
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return fmt.Errorf("attribute value contains a control character %q", r)
		}
	}
	return nil
}

// ValidateJobAttributes validates a whole attribute map: at most
// MaxJobAttributes entries, every key and value well-formed.
func ValidateJobAttributes(attributes map[string]string) error {
	if len(attributes) > MaxJobAttributes {
		return fmt.Errorf("a job takes at most %d attributes; got %d", MaxJobAttributes, len(attributes))
	}
	for key, value := range attributes {
		if err := ValidateJobAttributeKey(key); err != nil {
			return err
		}
		if err := ValidateJobAttributeValue(value); err != nil {
			return fmt.Errorf("attribute %q: %w", key, err)
		}
	}
	return nil
}

// CloneJobAttributes returns a copy of an attribute map, or nil when the
// source is empty.
func CloneJobAttributes(attributes map[string]string) map[string]string {
	if len(attributes) == 0 {
		return nil
	}
	out := make(map[string]string, len(attributes))
	for key, value := range attributes {
		out[key] = value
	}
	return out
}

// FilterJobsByAttributes keeps jobs whose stored attributes contain every
// key/value pair in filter with exact string equality. A nil or empty filter
// returns jobs unchanged. Job metadata is decoded in Go after the SQL query;
// there is no SQL expression for JSON-map equality.
func FilterJobsByAttributes(jobs []*Job, filter map[string]string) []*Job {
	if len(filter) == 0 {
		return jobs
	}
	filtered := make([]*Job, 0, len(jobs))
	for _, job := range jobs {
		if jobMatchesAttributes(job, filter) {
			filtered = append(filtered, job)
		}
	}
	return filtered
}

func jobMatchesAttributes(job *Job, filter map[string]string) bool {
	if job == nil || job.Metadata == nil || len(job.Metadata.Attributes) == 0 {
		return false
	}
	attributes := job.Metadata.Attributes
	for key, want := range filter {
		if got, ok := attributes[key]; !ok || got != want {
			return false
		}
	}
	return true
}
