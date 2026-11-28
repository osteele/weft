package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Planner side of `weft run --distinct-group` (db.CLIResourceOverrides
// .DistinctGroup; semantics in internal/db/distinct_group.go). The planner
// keeps grouped jobs apart so plans do not dead-end at the claim backstop:
//
//   - grouping never puts two members of one group in one execution unit
//     (sequential groups, merged candidates, GPU-slot packing);
//   - fresh offers for a unit with grouped jobs must carry a provider machine
//     identity and must not be on a machine another member holds;
//   - a reusable rental must report its machine, which no other member holds.
//
// The claim transaction and VerifyDistinctGroupLaunch remain the authority;
// everything here only narrows choices before them.

// jobDistinctGroupKeys returns the sorted distinct-group keys carried by jobs.
func jobDistinctGroupKeys(jobs []*db.Job) []string {
	var keys []string
	for _, job := range jobs {
		if group := job.RequestedDistinctGroup(); group != "" && !slices.Contains(keys, group) {
			keys = append(keys, group)
		}
	}
	slices.Sort(keys)
	return keys
}

// jobsRequireMachineIdentity reports whether any job carries a distinct group.
func jobsRequireMachineIdentity(jobs []*db.Job) bool {
	for _, job := range jobs {
		if job.RequestedDistinctGroup() != "" {
			return true
		}
	}
	return false
}

// jobsShareDistinctGroup reports whether combining the two job sets into one
// execution unit would put two members of one distinct group together. A job
// present in both sets (the same logical job) is not a second member.
func jobsShareDistinctGroup(a, b []*db.Job) bool {
	members := map[string]int64{}
	for _, job := range a {
		if group := job.RequestedDistinctGroup(); group != "" {
			members[group] = job.ID
		}
	}
	for _, job := range b {
		group := job.RequestedDistinctGroup()
		if group == "" {
			continue
		}
		if id, ok := members[group]; ok && id != job.ID {
			return true
		}
	}
	return false
}

// jobsContainDistinctGroupPair reports whether one execution unit already
// holds two members of one distinct group.
func jobsContainDistinctGroupPair(jobs []*db.Job) bool {
	members := map[string]int64{}
	for _, job := range jobs {
		group := job.RequestedDistinctGroup()
		if group == "" {
			continue
		}
		if id, ok := members[group]; ok && id != job.ID {
			return true
		}
		members[group] = job.ID
	}
	return false
}

// splitDistinctGroupPairs splits only the units that pair two members of one
// distinct group into single-job units, keeping every other unit intact.
func splitDistinctGroupPairs(groups []InstanceGroup) ([]InstanceGroup, bool) {
	changed := false
	for _, group := range groups {
		if jobsContainDistinctGroupPair(group.Jobs) {
			changed = true
			break
		}
	}
	if !changed {
		return groups, false
	}
	out := make([]InstanceGroup, 0, len(groups))
	for _, group := range groups {
		if jobsContainDistinctGroupPair(group.Jobs) {
			out = append(out, SplitToParallel([]InstanceGroup{group})...)
			continue
		}
		out = append(out, cloneInstanceGroupWithJobs(group, group.Jobs))
	}
	sortGroups(out)
	return out, true
}

// distinctGroupExcludedMachines returns the machines held by other members
// of every distinct group carried by jobs. Without the ledger nothing can be
// shown distinct, so a grouped unit fails rather than plans unchecked.
func distinctGroupExcludedMachines(ctx context.Context, database *sql.DB, jobs []*db.Job) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		group := job.RequestedDistinctGroup()
		if group == "" {
			continue
		}
		if database == nil {
			return nil, fmt.Errorf("distinct group %q: job ledger unavailable to verify held machines", group)
		}
		held, err := db.DistinctGroupHeldMachineKeys(ctx, database, group, job.ID)
		if err != nil {
			return nil, err
		}
		for key := range held {
			out[key] = struct{}{}
		}
	}
	return out, nil
}

// filterOffersForDistinctGroup keeps offers whose provider-qualified machine
// is known and not excluded. Unknown identity is not distinct.
func filterOffersForDistinctGroup(offers []cloud.Offer, excluded map[string]struct{}) []cloud.Offer {
	out := make([]cloud.Offer, 0, len(offers))
	for _, offer := range offers {
		key := offerMachineClaimKey(offer)
		if key == "" {
			continue
		}
		if _, held := excluded[key]; held {
			continue
		}
		out = append(out, offer)
	}
	return out
}

func distinctGroupUnsatisfied(jobs []*db.Job) error {
	return fmt.Errorf("distinct group %s: %w", strings.Join(jobDistinctGroupKeys(jobs), ", "), ErrDistinctGroupUnsatisfied)
}

// applyDistinctGroupMachineBlocks narrows raw offers for every unit carrying
// grouped jobs. It is part of applyPlanningOfferBlocks, so split, merged,
// packed, parallel and relaunch candidates all see the same exclusions.
func applyDistinctGroupMachineBlocks(ctx context.Context, database *sql.DB, raw []GroupRawOffers) []GroupRawOffers {
	if len(raw) == 0 {
		return raw
	}
	var out []GroupRawOffers
	for i := range raw {
		if raw[i].Err != nil || !jobsRequireMachineIdentity(raw[i].Group.Jobs) {
			continue
		}
		if out == nil {
			out = make([]GroupRawOffers, len(raw))
			copy(out, raw)
		}
		if jobsContainDistinctGroupPair(raw[i].Group.Jobs) {
			out[i].Offers = nil
			out[i].Err = fmt.Errorf("execution unit packs two jobs of distinct group %s onto one machine: %w",
				strings.Join(jobDistinctGroupKeys(raw[i].Group.Jobs), ", "), ErrDistinctGroupUnsatisfied)
			continue
		}
		excluded, err := distinctGroupExcludedMachines(ctx, database, raw[i].Group.Jobs)
		if err != nil {
			out[i].Offers = nil
			out[i].Err = fmt.Errorf("read distinct group holdings: %w", err)
			continue
		}
		filtered := filterOffersForDistinctGroup(raw[i].Offers, excluded)
		if len(raw[i].Offers) > 0 && len(filtered) == 0 {
			out[i].Offers = nil
			out[i].Err = distinctGroupUnsatisfied(raw[i].Group.Jobs)
			continue
		}
		out[i].Offers = filtered
	}
	if out == nil {
		return raw
	}
	return out
}

// distinctGroupReuseHolders loads which distinct groups hold a reusable
// rental's machine. Unknown identity leaves the capacity unloaded, which the
// matcher reads as unknown and refuses for grouped jobs.
func distinctGroupReuseHolders(ctx context.Context, database *sql.DB, inst *db.Launch) (map[string][]int64, bool, error) {
	if database == nil || inst == nil || db.ProviderMachineKey(inst.Provider, inst.MachineID) == "" {
		return nil, false, nil
	}
	holders, err := db.DistinctGroupHoldersOnMachine(ctx, database, inst.Provider, inst.MachineID)
	if err != nil {
		return nil, false, err
	}
	return holders, true, nil
}

// withDistinctGroupHolders loads machine holders for reusable rentals when
// any planned unit carries a grouped job. A read failure leaves that rental
// unknown, which refuses grouped jobs and leaves ungrouped jobs unaffected.
func withDistinctGroupHolders(ctx context.Context, database *sql.DB, reusable []InstanceCapacity, groups []InstanceGroup) []InstanceCapacity {
	grouped := false
	for _, group := range groups {
		if jobsRequireMachineIdentity(group.Jobs) {
			grouped = true
			break
		}
	}
	if !grouped || database == nil || len(reusable) == 0 {
		return reusable
	}
	out := make([]InstanceCapacity, len(reusable))
	copy(out, reusable)
	for i := range out {
		if out[i].DistinctGroupHoldersKnown {
			continue
		}
		holders, known, err := distinctGroupReuseHolders(ctx, database, out[i].Instance)
		if err != nil {
			slog.WarnContext(ctx, "distinct-group machine holders remain unknown",
				"component", "reuse", "launch_id", out[i].Instance.ID, "error", err)
			continue
		}
		out[i].DistinctGroupHolders, out[i].DistinctGroupHoldersKnown = holders, known
	}
	return out
}

// recordDistinctGroupHolder marks job as holding cap's machine for the rest of
// a planning pass. The map is copied so capacities cloned for scoring never
// alias each other's holder sets.
func recordDistinctGroupHolder(cap *InstanceCapacity, job *db.Job) {
	if cap == nil || job == nil {
		return
	}
	group := job.RequestedDistinctGroup()
	if group == "" {
		return
	}
	holders := make(map[string][]int64, len(cap.DistinctGroupHolders)+1)
	for key, ids := range cap.DistinctGroupHolders {
		holders[key] = append([]int64(nil), ids...)
	}
	holders[group] = append(holders[group], job.ID)
	cap.DistinctGroupHolders = holders
}

// recordDistinctGroupReuse propagates a pass-local reuse decision to every
// working rental on the same physical machine: separate rentals on one
// machine are still one machine for the group.
func recordDistinctGroupReuse(working []InstanceCapacity, chosen int, group InstanceGroup) {
	if chosen < 0 || chosen >= len(working) || !jobsRequireMachineIdentity(group.Jobs) || working[chosen].Instance == nil {
		return
	}
	key := db.ProviderMachineKey(working[chosen].Instance.Provider, working[chosen].Instance.MachineID)
	for i := range working {
		if working[i].Instance == nil {
			continue
		}
		if i != chosen && (key == "" || db.ProviderMachineKey(working[i].Instance.Provider, working[i].Instance.MachineID) != key) {
			continue
		}
		for _, job := range group.Jobs {
			recordDistinctGroupHolder(&working[i], job)
		}
	}
}

// verifyDistinctGroupAfterReadback is LaunchInstance's post-create gate for
// launches carrying grouped jobs, run after provider readback and before the
// launch is accepted. The observed machine is written first and checked
// second (see db.VerifyDistinctGroupLaunch), so racing launches cannot both
// pass on one machine. A refusal is a distinctMachinePostCreateConflictError,
// which the replan loop treats as a retryable offer failure: RunPod pods on a
// known held machine are kept as blockers when the caller collects them,
// exactly like --distinct-machines; unknown identity is destroyed.
func verifyDistinctGroupAfterReadback(ctx context.Context, database *sql.DB, launchID int64, provider cloud.Provider, providerInstID, observedMachineID string, holdBlocker bool) error {
	if observed := strings.TrimSpace(observedMachineID); observed != "" {
		if err := db.UpdateLaunchInstanceMetadata(database, launchID, &cloud.Instance{MachineID: observed}); err != nil {
			return fmt.Errorf("record observed machine for distinct group check: %w", err)
		}
	}
	err := db.VerifyDistinctGroupLaunch(ctx, database, launchID)
	if err == nil {
		return nil
	}
	var violation *db.DistinctGroupViolation
	if !errors.As(err, &violation) {
		return fmt.Errorf("distinct group check: %w", err)
	}
	return &distinctMachinePostCreateConflictError{
		LaunchID:   launchID,
		Provider:   provider,
		ProviderID: providerInstID,
		MachineKey: violation.MachineKey,
		Reason:     violation.Error(),
		KeepAlive:  holdBlocker && provider == cloud.ProviderRunpod && violation.MachineKey != "" && violation.HolderLaunchID != launchID,
	}
}

// matchDistinctGroupIntent rejects a reusable rental for a grouped job when
// the rental's machine is unknown, unverified, or held by another member.
func matchDistinctGroupIntent(job *db.Job, cap InstanceCapacity) (bool, string, MismatchCode) {
	group := job.RequestedDistinctGroup()
	if group == "" {
		return true, "", ""
	}
	inst := cap.Instance
	key := ""
	if inst != nil {
		key = db.ProviderMachineKey(inst.Provider, inst.MachineID)
	}
	if key == "" {
		return false, fmt.Sprintf("job is in distinct group %q but the instance's physical machine is not verified", group), MismatchDistinctGroupUnknown
	}
	if !cap.DistinctGroupHoldersKnown {
		return false, fmt.Sprintf("holders of machine %s are unknown for distinct group %q", key, group), MismatchDistinctGroupUnknown
	}
	for _, holder := range cap.DistinctGroupHolders[group] {
		if holder != job.ID {
			return false, fmt.Sprintf("distinct group %q already uses machine %s (job %d)", group, key, holder), MismatchDistinctGroup
		}
	}
	return true, "", ""
}
