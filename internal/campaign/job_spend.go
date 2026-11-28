package campaign

import (
	"fmt"
	"math"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/jobspend"
)

func bindInstanceSpendDeadline(s *cloud.SupervisorSettings, cents int, offer cloud.Offer, opts *cloud.CreateOpts, start time.Time) error {
	if cents <= 0 {
		return nil
	}
	rate := offer.CostPerHour
	if opts != nil && opts.MaxBidPrice > rate {
		rate = opts.MaxBidPrice
	}
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) || rate*1e6 >= float64(math.MaxInt64) {
		return fmt.Errorf("instance spend cap requires a known rental meter")
	}
	if int64(cents) > math.MaxInt64/10000 {
		return fmt.Errorf("instance spend cap overflow")
	}
	cap := int64(cents) * 10000
	duration, err := jobspend.AllowanceDuration(cap, int64(math.Ceil(rate*1e6)))
	if err != nil {
		return err
	}
	deadline := start.Add(duration)
	s.InstanceSpendDeadlineUnixNano = deadline.UnixNano()
	s.InstanceMaxSpendCents = cents
	s.InstanceSpendScope = "instance_total"
	return nil
}
