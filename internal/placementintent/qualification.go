package placementintent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"time"
)

const (
	// sdkProbeTimeout is the SDK's end-to-end SSH bound for one qualification
	// probe. The SDK divides what remains after its fixed overhead (about 15 s)
	// among its three remote checks, and a real check takes 10 to 25 s under
	// load, so a short bound leaves every check too little time and qualification
	// returns unknown for every host. The minimum the SDK accepts is 18 s.
	sdkProbeTimeout = 60 * time.Second
	// sdkProbeContextMargin keeps the caller's context open past the SDK's own
	// deadline, so a slow probe returns a typed unknown from the SDK instead of
	// being cancelled underneath it.
	sdkProbeContextMargin = 10 * time.Second
)

type Qualification struct {
	Binding       Binding         `json:"binding"`
	Host          string          `json:"host"`
	RequestSHA256 string          `json:"request_sha256"`
	ValidUntil    time.Time       `json:"valid_until"`
	SDK           json.RawMessage `json:"sdk"`
	Consumer      json.RawMessage `json:"consumer"`
}

type qualificationResponse struct {
	SchemaVersion     string          `json:"schema_version"`
	Component         string          `json:"component"`
	ConsumerAdmission string          `json:"consumer_admission"`
	Decision          string          `json:"decision"`
	Binding           Binding         `json:"binding"`
	Host              string          `json:"host"`
	RequestSHA256     string          `json:"request_sha256"`
	ValidUntil        string          `json:"valid_until"`
	Reasons           json.RawMessage `json:"reasons"`
}

type qualificationCommand func(context.Context, string, []string, []byte) ([]byte, error)

func runQualificationCommand(ctx context.Context, executable string, arguments []string, input []byte) ([]byte, error) {
	command := exec.CommandContext(ctx, executable, arguments...)
	command.Stdin = bytes.NewReader(input)
	var diagnostic bytes.Buffer
	command.Stderr = &diagnostic
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("%s placement qualification unavailable: %w: %s", executable, err, diagnostic.String())
	}
	return output, nil
}

// Qualify requires both native producers' current bound admissions. Weft does
// not reinterpret credentials, compute the SDK's canonical request digest, or
// extend either evidence lease. Failure is an operational hold, not job death.
func Qualify(ctx context.Context, intent *Intent, jobID, command, host string) (*Qualification, error) {
	return qualify(ctx, intent, jobID, command, host, time.Now, runQualificationCommand)
}

func qualify(ctx context.Context, intent *Intent, jobID, command, host string, now func() time.Time, run qualificationCommand) (*Qualification, error) {
	request, err := intent.RequestFor(jobID, host)
	if err != nil {
		return nil, err
	}
	if intent.CommandSHA256 != CommandDigest(command) {
		return nil, fmt.Errorf("placement qualification cannot change the retained command")
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode original placement qualification request: %w", err)
	}
	probeCtx, cancel := context.WithTimeout(ctx, sdkProbeTimeout+sdkProbeContextMargin)
	timeoutSeconds := strconv.Itoa(int(sdkProbeTimeout / time.Second))
	sdkJSON, err := run(probeCtx, "agent-execution", []string{"placement", "qualify", "--request", "-", "--timeout", timeoutSeconds}, requestJSON)
	cancel()
	if err != nil {
		return nil, err
	}
	var sdk qualificationResponse
	if err := json.Unmarshal(sdkJSON, &sdk); err != nil {
		return nil, fmt.Errorf("decode SDK placement qualification: %w", err)
	}
	if sdk.SchemaVersion != "agent-execution.placement-qualification/v1" || sdk.Component != "agent-execution" || sdk.ConsumerAdmission != "not_evaluated" {
		return nil, fmt.Errorf("SDK placement response does not declare the required native contract")
	}
	sdkExpiry, err := sdk.boundAdmission(request, now())
	if err != nil {
		return nil, fmt.Errorf("SDK placement admission: %w", err)
	}
	consumerInput, err := json.Marshal(struct {
		Request  json.RawMessage `json:"sdk_request"`
		Response json.RawMessage `json:"sdk_response"`
		Context  json.RawMessage `json:"consumer_context"`
	}{requestJSON, sdkJSON, intent.ConsumerContext})
	if err != nil {
		return nil, fmt.Errorf("encode bound consumer placement request: %w", err)
	}
	consumerCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	consumerJSON, err := run(consumerCtx, intent.Consumer, []string{"placement", "qualify", "--request", "-"}, consumerInput)
	cancel()
	if err != nil {
		return nil, err
	}
	var consumer qualificationResponse
	if err := json.Unmarshal(consumerJSON, &consumer); err != nil {
		return nil, fmt.Errorf("decode consumer placement qualification: %w", err)
	}
	if consumer.SchemaVersion != intent.Consumer+".placement-qualification/v1" || consumer.RequestSHA256 != sdk.RequestSHA256 {
		return nil, fmt.Errorf("consumer did not validate the same original SDK request digest")
	}
	consumerExpiry, err := consumer.boundAdmission(request, now())
	if err != nil {
		return nil, fmt.Errorf("consumer placement admission: %w", err)
	}
	if consumerExpiry.After(sdkExpiry) {
		return nil, fmt.Errorf("consumer placement admission extended original SDK evidence")
	}
	if !sdkExpiry.After(now()) {
		return nil, fmt.Errorf("SDK placement evidence expired during consumer qualification")
	}
	return &Qualification{
		Binding: request.Binding, Host: host, RequestSHA256: sdk.RequestSHA256,
		ValidUntil: consumerExpiry, SDK: sdkJSON, Consumer: consumerJSON,
	}, nil
}

func (response *qualificationResponse) boundAdmission(request Request, now time.Time) (time.Time, error) {
	if response.Binding != request.Binding || response.Host != request.Candidate.Host || !ValidDigest(response.RequestSHA256) {
		return time.Time{}, fmt.Errorf("response does not bind the original logical job, context and candidate")
	}
	if response.Decision != "admit" {
		return time.Time{}, fmt.Errorf("decision %q: %s", response.Decision, response.Reasons)
	}
	expiry, err := time.Parse(time.RFC3339Nano, response.ValidUntil)
	if err != nil || !expiry.After(now) {
		return time.Time{}, fmt.Errorf("original placement admission lease is absent or expired")
	}
	return expiry, nil
}

func (proof *Qualification) CurrentFor(intent *Intent, jobID, host string, now time.Time) error {
	if proof == nil || !proof.ValidUntil.After(now) {
		return fmt.Errorf("placement admission proof is absent or expired")
	}
	request, err := intent.RequestFor(jobID, host)
	if err != nil {
		return err
	}
	if proof.Binding != request.Binding || proof.Host != host || !ValidDigest(proof.RequestSHA256) {
		return fmt.Errorf("placement admission proof does not bind this original job and destination")
	}
	return nil
}
