// Package placementintent carries immutable producer-owned host pool authority.
package placementintent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
)

const Schema = "weft.host-placement-intent/v1"
const RequestSchema = "agent-execution.placement-qualification-request/v1"

type Binding struct {
	JobID          string `json:"job_id"`
	IdempotencyKey string `json:"idempotency_key"`
	ContextSHA256  string `json:"context_sha256"`
}

type Candidate struct {
	Host string `json:"host"`
}

// Request preserves all SDK-owned policy, worker and evidence inputs as JSON.
// Weft may bind the initial empty job ID and choose an original pool member;
// only the SDK and the named consumer evaluate their admission policies.
type Request struct {
	SchemaVersion  string          `json:"schema_version"`
	Binding        Binding         `json:"binding"`
	Candidate      Candidate       `json:"candidate"`
	Worker         json.RawMessage `json:"worker"`
	Subject        json.RawMessage `json:"subject"`
	Requester      json.RawMessage `json:"requester"`
	Limits         json.RawMessage `json:"limits"`
	ConsumerPolicy json.RawMessage `json:"consumer_policy"`
}

type Intent struct {
	SchemaVersion   string          `json:"schema_version"`
	Mode            string          `json:"mode"`
	Candidates      []string        `json:"candidates"`
	Consumer        string          `json:"consumer"`
	CommandSHA256   string          `json:"command_sha256"`
	SDKRequest      Request         `json:"sdk_request"`
	ConsumerContext json.RawMessage `json:"consumer_context"`
}

func Decode(reader io.Reader) (*Intent, error) {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var intent Intent
	if err := decoder.Decode(&intent); err != nil {
		return nil, fmt.Errorf("decode host placement intent: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("host placement intent contains more than one JSON value")
		}
		return nil, fmt.Errorf("decode trailing host placement intent: %w", err)
	}
	if err := intent.Validate(); err != nil {
		return nil, err
	}
	return &intent, nil
}

func (intent *Intent) Validate() error {
	if intent == nil || intent.SchemaVersion != Schema || intent.Mode != "pool" {
		return fmt.Errorf("unsupported host placement intent schema or mode")
	}
	if intent.Consumer != "agent-review" && intent.Consumer != "agent-offload" {
		return fmt.Errorf("unsupported host placement consumer %q", intent.Consumer)
	}
	if len(intent.Candidates) == 0 {
		return fmt.Errorf("host placement intent has no original pool candidates")
	}
	for index, host := range intent.Candidates {
		if host == "" || strings.TrimSpace(host) != host || slices.Contains(intent.Candidates[:index], host) {
			return fmt.Errorf("host placement intent has empty, noncanonical or duplicate candidates")
		}
	}
	if !ValidDigest(intent.CommandSHA256) {
		return fmt.Errorf("host placement intent has invalid command digest")
	}
	request := &intent.SDKRequest
	if request.SchemaVersion != RequestSchema || request.Binding.IdempotencyKey == "" || !ValidDigest(request.Binding.ContextSHA256) {
		return fmt.Errorf("host placement intent lacks a bound original SDK request")
	}
	if !intent.Allows(request.Candidate.Host) {
		return fmt.Errorf("original SDK candidate is outside the retained host pool")
	}
	for _, field := range []struct {
		name  string
		value json.RawMessage
	}{
		{"worker", request.Worker}, {"subject", request.Subject},
		{"requester", request.Requester}, {"limits", request.Limits},
		{"consumer_policy", request.ConsumerPolicy}, {"consumer_context", intent.ConsumerContext},
	} {
		value := bytes.TrimSpace(field.value)
		if len(value) < 2 || value[0] != '{' || !json.Valid(value) {
			return fmt.Errorf("host placement intent requires original %s object", field.name)
		}
	}
	return nil
}

func ValidDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	for _, char := range value {
		if !(char >= '0' && char <= '9' || char >= 'a' && char <= 'f') {
			return false
		}
	}
	return true
}

func CommandDigest(command string) string {
	digest := sha256.Sum256([]byte(command))
	return hex.EncodeToString(digest[:])
}

func (intent *Intent) Allows(host string) bool {
	return intent != nil && slices.Contains(intent.Candidates, host)
}

// ValidateAdmission distinguishes a new admission's empty SDK job binding from
// an explicit attachment to an existing logical job. It never changes authority.
func (intent *Intent) ValidateAdmission(command, jobID, initialHost string) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if intent.CommandSHA256 != CommandDigest(command) {
		return fmt.Errorf("host placement intent does not bind the exact job command")
	}
	if !intent.Allows(initialHost) {
		return fmt.Errorf("initial host %q is outside original placement pool", initialHost)
	}
	if jobID == "" {
		if intent.SDKRequest.Binding.JobID != "" {
			return fmt.Errorf("new admission cannot reuse an existing SDK job binding")
		}
	} else if intent.SDKRequest.Binding.JobID != jobID {
		return fmt.Errorf("host placement intent binds a different or absent logical job")
	}
	return nil
}

func (intent *Intent) RequestFor(jobID, host string) (Request, error) {
	if err := intent.Validate(); err != nil {
		return Request{}, err
	}
	if jobID == "" || !intent.Allows(host) {
		return Request{}, fmt.Errorf("placement qualification needs an original job and allowed host")
	}
	request := intent.SDKRequest
	if request.Binding.JobID != "" && request.Binding.JobID != jobID {
		return Request{}, fmt.Errorf("placement qualification cannot change the original job binding")
	}
	request.Binding.JobID = jobID
	request.Candidate.Host = host
	return request, nil
}
