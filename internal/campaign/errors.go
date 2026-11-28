package campaign

import "errors"

// ErrR2ClientRequired is returned when LaunchInstance is called without an R2 client.
var ErrR2ClientRequired = errors.New("R2Assets.Client is required for R2-based bootstrap")

// ErrNoLaunchGroups is returned when LaunchCampaign receives an empty groups list.
var ErrNoLaunchGroups = errors.New("no instance groups to launch")

// ErrNoReplacementOffer is returned when an offer disappears and no replacement
// can be found.
var ErrNoReplacementOffer = errors.New("no replacement offer found")

// ErrDistinctMachinesExhausted is returned when coverage anti-affinity removes
// every otherwise eligible offer.
var ErrDistinctMachinesExhausted = errors.New("all distinct machines covered or in-flight")

// ErrDistinctGroupUnsatisfied is returned when a job's --distinct-group removes
// every otherwise eligible offer: each remaining machine is held by another
// job in the group, or reports no provider physical identity to verify.
var ErrDistinctGroupUnsatisfied = errors.New("no verified physical machine left outside the job's distinct group")

// ErrMachineAffinityUnsatisfied is returned when machine affinity removes every
// otherwise eligible offer.
var ErrMachineAffinityUnsatisfied = errors.New("no offers on requested machine")

// ErrGPUAdmissionMachinesExhausted means all eligible machines already failed
// this job's torch CUDA preflight or positive GPU-occupancy admission.
var ErrGPUAdmissionMachinesExhausted = errors.New("all offers are on machines that already failed GPU admission")

// ErrOfferSnapshotUnavailable is returned when planning is restricted to a
// cached offer snapshot and no cached result exists for a requested group.
var ErrOfferSnapshotUnavailable = errors.New("offer fetch unavailable")

// A stopped launch keeps its termination outcome instead of being reclassified
// as a provider-create failure.
type launchStoppedBeforeCreateError struct {
	cause error
}

func (e *launchStoppedBeforeCreateError) Error() string {
	return "launch stopped before provider create"
}

func (e *launchStoppedBeforeCreateError) Unwrap() error {
	return e.cause
}
