package hosttelemetry

// Version is the on-disk host telemetry schema version.
const Version = 1

// Sample is one independent host/process observation. Optional measurements
// remain nil when they could not be observed; zero is a measured value.
type Sample struct {
	Version             int                `json:"version"`
	AttemptID           int64              `json:"attempt_id,omitempty"`
	Ts                  int64              `json:"ts"`
	TsUnixNano          int64              `json:"ts_unix_nano"`
	ElapsedS            float64            `json:"elapsed_s"`
	ElapsedClock        string             `json:"elapsed_clock"` // monotonic or wall_recovered
	CollectionDurationS float64            `json:"collection_duration_s"`
	Host                HostObservation    `json:"host"`
	Cgroup              CgroupObservation  `json:"cgroup"`
	Processes           ProcessObservation `json:"processes"`
	Observations        []Observation      `json:"observations"`
}

// Observation describes the provenance and outcome of one independently
// collected source. Status is observed, partial, unavailable, or unsupported.
type Observation struct {
	Source string `json:"source"`
	Scope  string `json:"scope"`
	Path   string `json:"path,omitempty"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// HostObservation contains counters visible to this collector, not necessarily
// physical-host-wide counters (for example, inside a container namespace).
type HostObservation struct {
	CPUTicks *CPUTicks `json:"cpu_ticks,omitempty"`
	Load1    *float64  `json:"load1,omitempty"`
	Load5    *float64  `json:"load5,omitempty"`
	Load15   *float64  `json:"load15,omitempty"`
	CPUPSI   *Pressure `json:"cpu_psi,omitempty"`
}

// CPUTicks are cumulative /proc/stat ticks since boot.
type CPUTicks struct {
	User    uint64 `json:"user"`
	Nice    uint64 `json:"nice"`
	System  uint64 `json:"system"`
	Idle    uint64 `json:"idle"`
	IOWait  uint64 `json:"iowait"`
	IRQ     uint64 `json:"irq"`
	SoftIRQ uint64 `json:"softirq"`
	Steal   uint64 `json:"steal"`
}

// Pressure is Linux PSI data; averages are percentages over their documented
// windows and TotalUS is cumulative stall time.
type Pressure struct {
	SomeAvg10   *float64 `json:"some_avg10,omitempty"`
	SomeAvg60   *float64 `json:"some_avg60,omitempty"`
	SomeAvg300  *float64 `json:"some_avg300,omitempty"`
	SomeTotalUS *uint64  `json:"some_total_us,omitempty"`
	FullAvg10   *float64 `json:"full_avg10,omitempty"`
	FullAvg60   *float64 `json:"full_avg60,omitempty"`
	FullAvg300  *float64 `json:"full_avg300,omitempty"`
	FullTotalUS *uint64  `json:"full_total_us,omitempty"`
}

// CgroupObservation contains counters for the cgroup containing the job
// process. The cgroup may contain unrelated processes; this is not an
// assertion of job-exclusive attribution.
type CgroupObservation struct {
	Version     *int      `json:"version,omitempty"`
	Path        string    `json:"path,omitempty"`
	CPUStatPath string    `json:"cpu_stat_path,omitempty"`
	Periods     *uint64   `json:"periods,omitempty"`
	Throttled   *uint64   `json:"throttled,omitempty"`
	ThrottledUS *uint64   `json:"throttled_us,omitempty"`
	QuotaUS     *int64    `json:"quota_us,omitempty"`
	PeriodUS    *uint64   `json:"period_us,omitempty"`
	CPUSet      []int     `json:"cpuset,omitempty"`
	CPUPSI      *Pressure `json:"cpu_psi,omitempty"`
}

// ProcessObservation aggregates context switches across identified job
// processes and retains each PID's start-time provenance to detect reuse.
type ProcessObservation struct {
	Scope                       string          `json:"scope,omitempty"`
	VoluntaryContextSwitches    *uint64         `json:"voluntary_context_switches,omitempty"`
	NonvoluntaryContextSwitches *uint64         `json:"nonvoluntary_context_switches,omitempty"`
	Members                     []ProcessMember `json:"members,omitempty"`
}

// ProcessMember contains a process identity and the sum of its visible
// threads' context switches.
type ProcessMember struct {
	PID            int            `json:"pid"`
	StartTimeTicks uint64         `json:"start_time_ticks"`
	Voluntary      uint64         `json:"voluntary_context_switches"`
	Nonvoluntary   uint64         `json:"nonvoluntary_context_switches"`
	Threads        []ThreadMember `json:"threads,omitempty"`
}

// ThreadMember preserves per-thread identity and counters from procfs.
type ThreadMember struct {
	TID            int    `json:"tid"`
	StartTimeTicks uint64 `json:"start_time_ticks"`
	Voluntary      uint64 `json:"voluntary_context_switches"`
	Nonvoluntary   uint64 `json:"nonvoluntary_context_switches"`
}
