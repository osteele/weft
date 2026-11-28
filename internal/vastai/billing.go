package vastai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

var errInvoicesNoCharges = errors.New("vastai: no reported instance charges")

// invoiceChargesResponse follows the documented raw show-charges response.
type invoiceChargesResponse struct {
	Success   *bool           `json:"success"`
	Results   []invoiceCharge `json:"results"`
	NextToken *string         `json:"next_token"`
}

type invoiceCharge struct {
	Type   string      `json:"type"`
	Source string      `json:"source"`
	Amount json.Number `json:"amount"`
}

// GetInstanceBilling reads every page of the official invoices-v1 charge
// endpoint. The CLI reports charges rounded to $0.001 and documents no
// finality signal, so returned totals are observations and Final is false.
func (c *Client) GetInstanceBilling(ctx context.Context, providerIDs []string, since time.Time) (map[string]cloud.InstanceBilling, error) {
	out := make(map[string]cloud.InstanceBilling)
	if len(providerIDs) == 0 {
		return out, nil
	}
	wanted := make(map[string]struct{}, len(providerIDs))
	for _, id := range providerIDs {
		if strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("vastai billing: empty provider instance ID")
		}
		wanted["instance-"+id] = struct{}{}
	}
	if since.IsZero() {
		return nil, fmt.Errorf("vastai billing: since time is required")
	}
	observed := time.Now()
	args := make([]string, 0, 16)
	args = append(args, "show", "invoices-v1", "--charges", "--charge-type", "instance", "--start-date", strconv.FormatInt(since.Unix(), 10), "--end-date", strconv.FormatInt(observed.Unix(), 10), "--limit", "100", "--latest-first", "--raw")
	baseArgsLen := len(args)
	var token *string
	seenTokens := map[string]struct{}{}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pageArgs := args[:baseArgsLen]
		if token != nil {
			pageArgs = append(pageArgs, "--next-token", *token)
		}
		b, err := c.runWithTimeout(instancePollTimeout, pageArgs...)
		if err != nil {
			return nil, fmt.Errorf("vastai billing query: %w", err)
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		var page invoiceChargesResponse
		if err := dec.Decode(&page); err != nil {
			return nil, fmt.Errorf("vastai billing: invalid invoices-v1 response: %w", err)
		}
		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			if err == nil {
				return nil, fmt.Errorf("vastai billing: unexpected trailing JSON value")
			}
			return nil, fmt.Errorf("vastai billing: invalid trailing response data: %w", err)
		}
		if page.Success == nil || !*page.Success || page.Results == nil {
			return nil, fmt.Errorf("vastai billing: invoices-v1 response missing successful results")
		}
		for _, row := range page.Results {
			if row.Type != "instance" || row.Source == "" || row.Amount == "" {
				return nil, fmt.Errorf("vastai billing: invalid instance charge row")
			}
			if _, ok := wanted[row.Source]; !ok {
				continue
			}
			micros, err := parseChargeMicros(row.Amount)
			if err != nil {
				return nil, fmt.Errorf("vastai billing: charge %s amount: %w", row.Source, err)
			}
			id := strings.TrimPrefix(row.Source, "instance-")
			prev, ok := out[id]
			if ok {
				if (micros > 0 && prev.TotalMicros > int64(^uint64(0)>>1)-micros) || (micros < 0 && prev.TotalMicros < -int64(^uint64(0)>>1)-1-micros) {
					return nil, fmt.Errorf("vastai billing: total overflow for %s", id)
				}
				micros += prev.TotalMicros
			}
			out[id] = cloud.InstanceBilling{ProviderInstanceID: id, TotalMicros: micros, Source: "vastai show invoices-v1 charges", ObservedAt: observed, Final: false}
		}
		token = page.NextToken
		if token == nil || *token == "" {
			break
		}
		if _, exists := seenTokens[*token]; exists {
			return nil, fmt.Errorf("vastai billing: repeated pagination token")
		}
		seenTokens[*token] = struct{}{}
	}
	if len(out) == 0 {
		return out, errInvoicesNoCharges
	}
	return out, nil
}

// parseChargeMicros converts a JSON decimal to USD micros without allocation,
// floating-point rounding, or precision loss.
func parseChargeMicros(raw json.Number) (int64, error) {
	s := raw.String()
	if s == "" {
		return 0, fmt.Errorf("missing amount")
	}
	i, negative := 0, false
	if s[i] == '-' {
		negative = true
		i++
		if i == len(s) {
			return 0, fmt.Errorf("invalid decimal %q", s)
		}
	}

	integerStart := i
	if s[i] == '0' {
		i++
		if i < len(s) && isDecimalDigit(s[i]) {
			return 0, fmt.Errorf("invalid decimal %q", s)
		}
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && isDecimalDigit(s[i]) {
			i++
		}
	} else {
		return 0, fmt.Errorf("invalid decimal %q", s)
	}
	integerDigits := i - integerStart

	fractionDigits := 0
	if i < len(s) && s[i] == '.' {
		i++
		fractionStart := i
		for i < len(s) && isDecimalDigit(s[i]) {
			i++
		}
		fractionDigits = i - fractionStart
		if fractionDigits == 0 {
			return 0, fmt.Errorf("invalid decimal %q", s)
		}
	}

	exponent := 0
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		exponentNegative := false
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			exponentNegative = s[i] == '-'
			i++
		}
		expStart := i
		// Saturation at a token-length-derived bound is enough to determine
		// exactness and int64 overflow without risking exponent arithmetic overflow.
		expLimit := len(s) + 16
		for i < len(s) && isDecimalDigit(s[i]) {
			digit := int(s[i] - '0')
			if exponent < expLimit {
				if exponent > (expLimit-digit)/10 {
					exponent = expLimit
				} else {
					exponent = exponent*10 + digit
				}
			}
			i++
		}
		if i == expStart {
			return 0, fmt.Errorf("invalid decimal %q", s)
		}
		if exponentNegative {
			exponent = -exponent
		}
	}
	if i != len(s) {
		return 0, fmt.Errorf("invalid decimal %q", s)
	}

	digitCount := integerDigits + fractionDigits
	scale := fractionDigits - exponent - 6
	retainedDigits := digitCount
	if scale > 0 {
		retainedDigits -= scale
	}
	var ordinal int
	nonzero := false
	for j := integerStart; j < len(s) && s[j] != 'e' && s[j] != 'E'; j++ {
		if s[j] == '.' {
			continue
		}
		if s[j] != '0' {
			nonzero = true
			if scale > 0 && ordinal >= retainedDigits {
				return 0, fmt.Errorf("amount %q is not an exact number of USD micros", s)
			}
		}
		ordinal++
	}
	if !nonzero {
		return 0, nil
	}
	if retainedDigits <= 0 {
		return 0, fmt.Errorf("amount %q is not an exact number of USD micros", s)
	}

	maxInt64 := int64(^uint64(0) >> 1)
	limit := -maxInt64
	if negative {
		limit = -maxInt64 - 1
	}
	accumulator := int64(0)
	started := false
	ordinal = 0
	for j := integerStart; j < len(s) && s[j] != 'e' && s[j] != 'E' && ordinal < retainedDigits; j++ {
		if s[j] == '.' {
			continue
		}
		digit := int64(s[j] - '0')
		ordinal++
		if !started && digit == 0 {
			continue
		}
		started = true
		if accumulator < limit/10 {
			return 0, fmt.Errorf("amount %q overflows int64 USD micros", s)
		}
		accumulator *= 10
		if accumulator < limit+digit {
			return 0, fmt.Errorf("amount %q overflows int64 USD micros", s)
		}
		accumulator -= digit
	}
	if scale < 0 {
		zeros := -scale
		for ; zeros > 0; zeros-- {
			if accumulator < limit/10 {
				return 0, fmt.Errorf("amount %q overflows int64 USD micros", s)
			}
			accumulator *= 10
		}
	}
	if negative {
		return accumulator, nil
	}
	return -accumulator, nil
}

func isDecimalDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

var _ cloud.BillingClient = (*Client)(nil)
