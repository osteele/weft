package runpod

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/cloud"
)

// typedCreateRejectionEnvelope is the leading fragment of v2Problem.Error():
// RunPod's versioned API renders every application/problem+json rejection as
// "runpod v2 HTTP <status>: <detail>". The envelope — not the human-readable
// detail — is the durable, versioned provenance that a retained create-failure
// receipt carries.
const typedCreateRejectionEnvelope = "runpod v2 HTTP"

// typedCreateRejectionWrapTexts are the wrap texts the weft create path itself
// can place in front of the provider envelope: the retry-class sentinels and
// the create operation tag. A retained receipt is the create call's own error
// rendering, so anything else before the envelope means the envelope is quoted
// material, not this create's rejection.
var typedCreateRejectionWrapTexts = map[string]bool{
	cloud.ErrOfferUnavailable.Error():       true,
	cloud.ErrAccountCreditExhausted.Error(): true,
	cloud.ErrProviderRejected.Error():       true,
	"create pod":                            true,
}

// isKnownCreateWrapChain reports whether a receipt prefix is composed solely of
// known create-path wraps, each ending in ": ".
func isKnownCreateWrapChain(prefix string) bool {
	if !strings.HasSuffix(prefix, ": ") {
		return false
	}
	for _, segment := range strings.Split(strings.TrimSuffix(prefix, ": "), ": ") {
		if segment == "" || !typedCreateRejectionWrapTexts[segment] {
			return false
		}
	}
	return true
}

// TypedCreateRejectionStatus reports whether a retained create-failure receipt
// is RunPod's typed, versioned synchronous rejection of the create call, and
// returns the problem status when it is.
//
// The receipt must be the error rendering the create call returned: the
// envelope appears at the start of the receipt or is preceded only by weft's
// own create-path sentinel and operation wraps. The provider's human-readable
// detail is never matched. Only 4xx problem statuses classify: a 4xx response
// to a synchronous create request documents a refused request with no
// allocation. 408 stays excluded because a server-side request timeout may
// still have processed the create, and 5xx responses, transport failures, and
// timeouts generally leave allocation unknown.
func TypedCreateRejectionStatus(receipt string) (int, bool) {
	firstLine, _, _ := strings.Cut(receipt, "\n")
	idx := strings.Index(firstLine, typedCreateRejectionEnvelope)
	if idx < 0 {
		return 0, false
	}
	if idx > 0 && !isKnownCreateWrapChain(firstLine[:idx]) {
		return 0, false
	}
	rest := strings.TrimPrefix(firstLine[idx+len(typedCreateRejectionEnvelope):], " ")
	digits := rest
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			digits = digits[:i]
			break
		}
	}
	if len(digits) != 3 {
		return 0, false
	}
	status, err := strconv.Atoi(digits)
	if err != nil || !strings.HasPrefix(rest[len(digits):], ":") {
		return 0, false
	}
	if status < 400 || status > 499 || status == http.StatusRequestTimeout {
		return 0, false
	}
	return status, true
}
