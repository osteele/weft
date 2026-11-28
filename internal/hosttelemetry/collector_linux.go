//go:build linux

package hosttelemetry

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func collect(root string, pid, pgid int, started, now time.Time) Sample {
	clock := "monotonic"
	if started == started.Round(0) {
		clock = "wall_recovered"
	}
	s := Sample{Version: Version, Ts: now.Unix(), TsUnixNano: now.UnixNano(), ElapsedS: now.Sub(started).Seconds(), ElapsedClock: clock, Observations: make([]Observation, 0, 7)}
	if s.ElapsedS < 0 {
		s.ElapsedS = 0
	}
	observeHost(root, &s)
	observeCgroup(root, pid, &s)
	observeProcesses(root, pid, pgid, &s)
	return s
}

func readFile(root, name string) ([]byte, error) {
	if filepath.IsAbs(name) {
		if name == root || strings.HasPrefix(name, root+string(os.PathSeparator)) {
			return os.ReadFile(name)
		}
		if root == "/proc" {
			return os.ReadFile(name)
		}
		return os.ReadFile(filepath.Join(filepath.Dir(root), strings.TrimPrefix(name, "/")))
	}
	return os.ReadFile(filepath.Join(root, name))
}
func addObservation(s *Sample, source, scope, path, status string, err error) {
	o := Observation{Source: source, Scope: scope, Path: path, Status: status}
	if err != nil {
		o.Error = err.Error()
	}
	s.Observations = append(s.Observations, o)
}

func observeHost(root string, s *Sample) {
	data, err := readFile(root, "stat")
	if err != nil {
		addObservation(s, "proc_stat", "observer-visible proc", "stat", "unavailable", err)
	} else {
		var label string
		var values [8]uint64
		found := false
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "cpu ") {
				fields := strings.Fields(line)
				if len(fields) >= 9 {
					label = fields[0]
					ok := true
					for i := range values {
						values[i], err = strconv.ParseUint(fields[i+1], 10, 64)
						if err != nil {
							ok = false
							break
						}
					}
					if ok {
						found = true
					}
				}
				break
			}
		}
		if found {
			s.Host.CPUTicks = &CPUTicks{User: values[0], Nice: values[1], System: values[2], Idle: values[3], IOWait: values[4], IRQ: values[5], SoftIRQ: values[6], Steal: values[7]}
			addObservation(s, "proc_stat", "observer-visible proc", label, "observed", nil)
		} else {
			addObservation(s, "proc_stat", "observer-visible proc", "stat", "unavailable", fmt.Errorf("aggregate cpu counters missing or malformed"))
		}
	}
	data, err = readFile(root, "loadavg")
	if err != nil {
		addObservation(s, "loadavg", "observer-visible proc", "loadavg", "unavailable", err)
	} else {
		f := strings.Fields(string(data))
		if len(f) >= 3 {
			a, e1 := strconv.ParseFloat(f[0], 64)
			b, e2 := strconv.ParseFloat(f[1], 64)
			c, e3 := strconv.ParseFloat(f[2], 64)
			if e1 == nil && e2 == nil && e3 == nil {
				s.Host.Load1 = &a
				s.Host.Load5 = &b
				s.Host.Load15 = &c
				addObservation(s, "loadavg", "observer-visible proc", "loadavg", "observed", nil)
			} else {
				addObservation(s, "loadavg", "observer-visible proc", "loadavg", "unavailable", fmt.Errorf("malformed load averages"))
			}
		} else {
			addObservation(s, "loadavg", "observer-visible proc", "loadavg", "unavailable", fmt.Errorf("missing load averages"))
		}
	}
	data, err = readFile(root, "pressure/cpu")
	if err != nil {
		addObservation(s, "cpu_psi", "observer-visible proc", "pressure/cpu", "unavailable", err)
	} else if pressure, e := parsePressure(string(data)); e != nil {
		addObservation(s, "cpu_psi", "observer-visible proc", "pressure/cpu", "partial", e)
	} else {
		s.Host.CPUPSI = pressure
		addObservation(s, "cpu_psi", "observer-visible proc", "pressure/cpu", "observed", nil)
	}
}

func parsePressure(text string) (*Pressure, error) {
	p := &Pressure{}
	seen := map[string]bool{}
	issues := []string{}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || (fields[0] != "some" && fields[0] != "full") {
			continue
		}
		name := fields[0]
		seen[name] = true
		values := make(map[string]string, len(fields)-1)
		for _, item := range fields[1:] {
			kv := strings.SplitN(item, "=", 2)
			if len(kv) == 2 {
				values[kv[0]] = kv[1]
			}
		}
		avgFields := []struct {
			name string
			dst  **float64
		}{}
		var total **uint64
		if name == "some" {
			avgFields = []struct {
				name string
				dst  **float64
			}{{"avg10", &p.SomeAvg10}, {"avg60", &p.SomeAvg60}, {"avg300", &p.SomeAvg300}}
			total = &p.SomeTotalUS
		} else {
			avgFields = []struct {
				name string
				dst  **float64
			}{{"avg10", &p.FullAvg10}, {"avg60", &p.FullAvg60}, {"avg300", &p.FullAvg300}}
			total = &p.FullTotalUS
		}
		for _, field := range avgFields {
			value, ok := values[field.name]
			if !ok {
				issues = append(issues, name+" missing "+field.name)
				continue
			}
			parsed, err := strconv.ParseFloat(value, 64)
			if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
				issues = append(issues, name+" has invalid "+field.name)
				continue
			}
			*field.dst = &parsed
		}
		value, ok := values["total"]
		if !ok {
			issues = append(issues, name+" missing total")
		} else if parsed, err := strconv.ParseUint(value, 10, 64); err != nil {
			issues = append(issues, name+" has invalid total")
		} else {
			*total = &parsed
		}
	}
	if !seen["some"] {
		issues = append(issues, "some pressure line missing")
	}
	if len(issues) > 0 {
		return p, fmt.Errorf("%s", strings.Join(issues, "; "))
	}
	return p, nil
}

type cgEntry struct {
	hierarchy   string
	controllers []string
	path        string
}
type cgMount struct{ root, point, fsType, super string }

func observeCgroup(root string, pid int, s *Sample) {
	if pid <= 0 {
		addObservation(s, "cgroup", "job process cgroup", "", "unavailable", fmt.Errorf("invalid job pid"))
		return
	}
	entries, err := readCgroupEntries(root, pid)
	if err != nil {
		addObservation(s, "cgroup", "job process cgroup", "", "unavailable", err)
		return
	}
	mounts, err := readCgroupMounts(root, pid)
	if err != nil {
		addObservation(s, "cgroup", "job process cgroup", "mountinfo", "unavailable", err)
		return
	}
	entry, _, version, mountPath, ok := resolveCPU(root, entries, mounts)
	if !ok {
		addObservation(s, "cgroup", "job process cgroup", "mountinfo", "unavailable", fmt.Errorf("CPU cgroup membership has no matching visible mount"))
		return
	}
	ver := version
	s.Cgroup.Version = &ver
	s.Cgroup.Path = entry.path
	s.Cgroup.CPUStatPath = filepath.Join(mountPath, "cpu.stat")
	addObservation(s, "cgroup_membership", "visible cgroup", mountPath, "observed", nil)
	if version == 2 {
		observeCgroupV2(root, mountPath, s)
	} else {
		observeCgroupV1(root, pid, mountPath, s)
	}
}
func readCgroupEntries(root string, pid int) ([]cgEntry, error) {
	b, e := readFile(root, fmt.Sprintf("%d/cgroup", pid))
	if e != nil {
		return nil, e
	}
	out := []cgEntry{}
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		p := strings.SplitN(l, ":", 3)
		if len(p) != 3 {
			continue
		}
		cs := []string{}
		if p[1] != "" {
			cs = strings.Split(p[1], ",")
		}
		out = append(out, cgEntry{p[0], cs, cleanCgroupPath(p[2])})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid cgroup memberships")
	}
	return out, nil
}
func cleanCgroupPath(p string) string { p = filepath.Clean("/" + p); return p }
func readCgroupMounts(root string, pid int) ([]cgMount, error) {
	b, e := readFile(root, fmt.Sprintf("%d/mountinfo", pid))
	if e != nil {
		return nil, e
	}
	out := []cgMount{}
	for _, l := range strings.Split(string(b), "\n") {
		parts := strings.Split(l, " - ")
		if len(parts) != 2 {
			continue
		}
		left := strings.Fields(parts[0])
		right := strings.Fields(parts[1])
		if len(left) < 5 || len(right) < 3 || (right[0] != "cgroup" && right[0] != "cgroup2") {
			continue
		}
		r, _ := unescapeMount(left[3])
		pt, _ := unescapeMount(left[4])
		out = append(out, cgMount{r, pt, right[0], right[2]})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no visible cgroup mounts in process mountinfo")
	}
	return out, nil
}
func unescapeMount(v string) (string, error) {
	repl := strings.NewReplacer("\\040", " ", "\\011", "\t", "\\012", "\n", "\\134", "\\")
	return repl.Replace(v), nil
}
func resolveCPU(procRoot string, entries []cgEntry, mounts []cgMount) (cgEntry, cgMount, int, string, bool) {
	for _, mount := range mounts {
		if mount.fsType != "cgroup2" {
			continue
		}
		for _, entry := range entries {
			if entry.hierarchy == "0" && len(entry.controllers) == 0 {
				if path, ok := mapCgroupPath(mount, entry.path); ok {
					return entry, mount, 2, path, true
				}
			}
		}
	}
	controllerData, err := readFile(procRoot, "cgroups")
	if err != nil {
		return cgEntry{}, cgMount{}, 0, "", false
	}
	hierarchies := parseControllerHierarchies(string(controllerData))
	for _, mount := range mounts {
		if mount.fsType != "cgroup" || !contains(strings.Split(mount.super, ","), "cpu") {
			continue
		}
		for _, entry := range entries {
			if !contains(entry.controllers, "cpu") {
				continue
			}
			hierarchy, ok := hierarchies["cpu"]
			if !ok || hierarchy.id != entry.hierarchy || !hierarchy.enabled {
				continue
			}
			if path, ok := mapCgroupPath(mount, entry.path); ok {
				return entry, mount, 1, path, true
			}
		}
	}
	return cgEntry{}, cgMount{}, 0, "", false
}

type controllerHierarchy struct {
	id      string
	enabled bool
}

func parseControllerHierarchies(text string) map[string]controllerHierarchy {
	result := make(map[string]controllerHierarchy)
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 4 {
			continue
		}
		result[fields[0]] = controllerHierarchy{id: fields[1], enabled: fields[3] == "1"}
	}
	return result
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
func mapCgroupPath(m cgMount, cgroup string) (string, bool) {
	root := cleanCgroupPath(m.root)
	cg := cleanCgroupPath(cgroup)
	rel := ""
	if root == "/" {
		rel = strings.TrimPrefix(cg, "/")
	} else if cg == root {
		rel = ""
	} else if strings.HasPrefix(cg, root+"/") {
		rel = strings.TrimPrefix(cg[len(root):], "/")
	} else {
		return "", false
	}
	return filepath.Join(filepath.Clean(m.point), rel), true
}

func observeCgroupV2(root, mountPath string, s *Sample) {
	base := filepath.Join(mountPath, "cpu.stat")
	b, err := readFile(root, base)
	if err != nil {
		addObservation(s, "cgroup_cpu", "visible cgroup", base, "unavailable", err)
	} else {
		values := parseKeyValues(string(b))
		if value, ok := values["nr_periods"]; ok {
			s.Cgroup.Periods = &value
		}
		if value, ok := values["nr_throttled"]; ok {
			s.Cgroup.Throttled = &value
		}
		if value, ok := values["throttled_usec"]; ok {
			s.Cgroup.ThrottledUS = &value
		}
		if s.Cgroup.Periods != nil && s.Cgroup.Throttled != nil && s.Cgroup.ThrottledUS != nil {
			addObservation(s, "cgroup_cpu", "visible cgroup", base, "observed", nil)
		} else {
			addObservation(s, "cgroup_cpu", "visible cgroup", base, "partial", fmt.Errorf("cpu.stat lacks one or more throttle counters"))
		}
	}
	quota, period, err := readV2CPU(root, mountPath)
	if err == nil {
		s.Cgroup.QuotaUS = &quota
		s.Cgroup.PeriodUS = &period
	} else {
		addObservation(s, "cgroup_cpu_limit", "visible cgroup", mountPath, "unavailable", err)
	}
	cpus, err := readFirst(root, filepath.Join(mountPath, "cpuset.cpus.effective"), filepath.Join(mountPath, "cpuset.cpus"))
	if err == nil {
		if ids, parseErr := parseCPUSet(string(cpus)); parseErr == nil {
			s.Cgroup.CPUSet = ids
		} else {
			addObservation(s, "cgroup_cpuset", "visible cgroup", mountPath, "partial", parseErr)
		}
	} else {
		addObservation(s, "cgroup_cpuset", "visible cgroup", mountPath, "unavailable", err)
	}
	observeCgroupPSI(root, mountPath, s)
}
func observeCgroupV1(root string, pid int, mountPath string, s *Sample) {
	base := filepath.Join(mountPath, "cpu.stat")
	b, err := readFile(root, base)
	if err != nil {
		addObservation(s, "cgroup_cpu", "visible cgroup", base, "unavailable", err)
	} else {
		values := parseKeyValues(string(b))
		if value, ok := values["nr_periods"]; ok {
			s.Cgroup.Periods = &value
		}
		if value, ok := values["nr_throttled"]; ok {
			s.Cgroup.Throttled = &value
		}
		if value, ok := values["throttled_time"]; ok {
			us := value / 1000
			s.Cgroup.ThrottledUS = &us
		}
		if s.Cgroup.Periods != nil && s.Cgroup.Throttled != nil && s.Cgroup.ThrottledUS != nil {
			addObservation(s, "cgroup_cpu", "visible cgroup", base, "observed", nil)
		} else {
			addObservation(s, "cgroup_cpu", "visible cgroup", base, "partial", fmt.Errorf("cpu.stat lacks one or more throttle counters"))
		}
	}
	quota, err := readFile(root, filepath.Join(mountPath, "cpu.cfs_quota_us"))
	if err == nil {
		if value, parseErr := strconv.ParseInt(strings.TrimSpace(string(quota)), 10, 64); parseErr == nil && (value == -1 || value > 0) {
			s.Cgroup.QuotaUS = &value
		}
	}
	period, err := readFile(root, filepath.Join(mountPath, "cpu.cfs_period_us"))
	if err == nil {
		if value, parseErr := strconv.ParseUint(strings.TrimSpace(string(period)), 10, 64); parseErr == nil && value > 0 {
			s.Cgroup.PeriodUS = &value
		}
	}
	if s.Cgroup.QuotaUS == nil || s.Cgroup.PeriodUS == nil {
		addObservation(s, "cgroup_cpu_limit", "visible cgroup", mountPath, "unavailable", fmt.Errorf("cpu quota/period unavailable"))
	}
	data, err := readControllerFile(root, "cpuset", "cpuset.effective_cpus", pid)
	if err != nil {
		data, err = readControllerFile(root, "cpuset", "cpuset.cpus", pid)
	}
	if err == nil {
		if ids, parseErr := parseCPUSet(string(data)); parseErr == nil {
			s.Cgroup.CPUSet = ids
		} else {
			addObservation(s, "cgroup_cpuset", "visible cgroup", "cpuset.cpus", "partial", parseErr)
		}
	} else {
		addObservation(s, "cgroup_cpuset", "visible cgroup", "cpuset.cpus", "unavailable", err)
	}
	observeCgroupPSI(root, mountPath, s)
}
func readControllerFile(root, controller, name string, pid int) ([]byte, error) {
	entries, err := readCgroupEntries(root, pid)
	if err != nil {
		return nil, err
	}
	mounts, err := readCgroupMounts(root, pid)
	if err != nil {
		return nil, err
	}
	controllerData, err := readFile(root, "cgroups")
	if err != nil {
		return nil, err
	}
	hierarchies := parseControllerHierarchies(string(controllerData))
	for _, entry := range entries {
		if !contains(entry.controllers, controller) {
			continue
		}
		hierarchy, ok := hierarchies[controller]
		if !ok || hierarchy.id != entry.hierarchy || !hierarchy.enabled {
			continue
		}
		for _, mount := range mounts {
			if mount.fsType != "cgroup" || !contains(strings.Split(mount.super, ","), controller) {
				continue
			}
			if path, ok := mapCgroupPath(mount, entry.path); ok {
				return readFile(root, filepath.Join(path, name))
			}
		}
	}
	return nil, fmt.Errorf("%s controller mount unavailable or hierarchy does not match", controller)
}
func readV2CPU(root, path string) (int64, uint64, error) {
	data, err := readFile(root, filepath.Join(path, "cpu.max"))
	if err != nil {
		return 0, 0, err
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return 0, 0, fmt.Errorf("malformed cpu.max")
	}
	period, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil || period == 0 {
		return 0, 0, fmt.Errorf("invalid cpu.max period")
	}
	if fields[0] == "max" {
		return -1, period, nil
	}
	quota, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || quota <= 0 {
		return 0, 0, fmt.Errorf("invalid cpu.max quota")
	}
	return quota, period, nil
}
func readFirst(root string, paths ...string) ([]byte, error) {
	var last error
	for _, p := range paths {
		b, e := readFile(root, p)
		if e == nil {
			return b, nil
		}
		last = e
	}
	return nil, last
}
func parseKeyValues(text string) map[string]uint64 {
	m := map[string]uint64{}
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) != 2 {
			continue
		}
		v, e := strconv.ParseUint(f[1], 10, 64)
		if e == nil {
			m[f[0]] = v
		}
	}
	return m
}
func parseCPUSet(text string) ([]int, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, fmt.Errorf("cpuset is empty; effective CPU set is unknown")
	}
	set := map[int]bool{}
	for _, part := range strings.Split(text, ",") {
		ends := strings.SplitN(part, "-", 2)
		lo, err := strconv.Atoi(ends[0])
		if err != nil || lo < 0 {
			return nil, fmt.Errorf("invalid cpuset %q", text)
		}
		hi := lo
		if len(ends) == 2 {
			hi, err = strconv.Atoi(ends[1])
			if err != nil || hi < lo || hi-lo > 1_000_000 {
				return nil, fmt.Errorf("invalid cpuset range %q", part)
			}
		}
		for n := lo; n <= hi; n++ {
			set[n] = true
		}
	}
	out := make([]int, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sortInts(out)
	return out, nil
}
func sortInts(a []int) {
	for i := 1; i < len(a); i++ {
		v := a[i]
		j := i - 1
		for j >= 0 && a[j] > v {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}
func observeCgroupPSI(root, path string, s *Sample) {
	b, e := readFile(root, filepath.Join(path, "cpu.pressure"))
	if e != nil {
		addObservation(s, "cgroup_cpu_psi", "visible cgroup", filepath.Join(path, "cpu.pressure"), "unavailable", e)
		return
	}
	p, e := parsePressure(string(b))
	s.Cgroup.CPUPSI = p
	if e != nil {
		addObservation(s, "cgroup_cpu_psi", "visible cgroup", filepath.Join(path, "cpu.pressure"), "partial", e)
	} else {
		addObservation(s, "cgroup_cpu_psi", "visible cgroup", filepath.Join(path, "cpu.pressure"), "observed", nil)
	}
}

func observeProcesses(root string, pid, pgid int, s *Sample) {
	members, scanPartial, err := jobProcesses(root, pid, pgid)
	scope := "job process group and descendants, including visible threads; PID/TID start-time fenced"
	if err != nil {
		addObservation(s, "process_context_switches", scope, "/proc", "unavailable", err)
		return
	}
	var voluntary, nonvol uint64
	result := make([]ProcessMember, 0, len(members))
	partial := scanPartial
	for _, process := range members {
		stat, err := readFile(root, fmt.Sprintf("%d/stat", process.pid))
		if err != nil {
			partial = true
			continue
		}
		parsed, err := parseProcStat(string(stat))
		if err != nil || parsed.start != process.start {
			partial = true
			continue
		}
		taskDir := filepath.Join(root, fmt.Sprintf("%d/task", process.pid))
		tasks, err := os.ReadDir(taskDir)
		if err != nil {
			partial = true
			continue
		}
		member := ProcessMember{PID: process.pid, StartTimeTicks: process.start, Threads: make([]ThreadMember, 0, len(tasks))}
		for _, task := range tasks {
			tid, err := strconv.Atoi(task.Name())
			if err != nil || !task.IsDir() {
				continue
			}
			threadStatPath := filepath.Join(taskDir, task.Name(), "stat")
			threadStat, err := readFile(root, threadStatPath)
			if err != nil {
				partial = true
				continue
			}
			threadIdentity, err := parseProcStat(string(threadStat))
			if err != nil || (tid == process.pid && threadIdentity.start != process.start) {
				partial = true
				continue
			}
			status, err := readFile(root, filepath.Join(taskDir, task.Name(), "status"))
			if err != nil {
				partial = true
				continue
			}
			v, n, err := parseContextSwitches(string(status))
			if err != nil {
				partial = true
				continue
			}
			afterThreadStat, err := readFile(root, threadStatPath)
			if err != nil {
				partial = true
				continue
			}
			afterThreadIdentity, err := parseProcStat(string(afterThreadStat))
			if err != nil || afterThreadIdentity.start != threadIdentity.start {
				partial = true
				continue
			}
			member.Voluntary += v
			member.Nonvoluntary += n
			member.Threads = append(member.Threads, ThreadMember{TID: tid, StartTimeTicks: threadIdentity.start, Voluntary: v, Nonvoluntary: n})
		}
		after, err := readFile(root, fmt.Sprintf("%d/stat", process.pid))
		if err != nil {
			partial = true
			continue
		}
		afterIdentity, err := parseProcStat(string(after))
		if err != nil || afterIdentity.start != process.start || len(member.Threads) == 0 {
			partial = true
			continue
		}
		voluntary += member.Voluntary
		nonvol += member.Nonvoluntary
		result = append(result, member)
	}
	s.Processes.Scope = scope
	s.Processes.Members = result
	s.Processes.VoluntaryContextSwitches = &voluntary
	s.Processes.NonvoluntaryContextSwitches = &nonvol
	if partial {
		addObservation(s, "process_context_switches", scope, "/proc", "partial", fmt.Errorf("one or more process/thread records exited, changed identity, or were inaccessible"))
	} else {
		addObservation(s, "process_context_switches", scope, "/proc", "observed", nil)
	}
}

type procMember struct {
	pid    int
	parent int
	pgrp   int
	start  uint64
}
type procStat struct {
	parent, pgrp int
	start        uint64
}

func parseProcStat(text string) (procStat, error) {
	close := strings.LastIndex(text, ")")
	if close < 0 || close+2 >= len(text) {
		return procStat{}, fmt.Errorf("malformed proc stat")
	}
	f := strings.Fields(text[close+1:])
	if len(f) < 20 {
		return procStat{}, fmt.Errorf("short proc stat")
	}
	parent, e := strconv.Atoi(f[1])
	if e != nil {
		return procStat{}, e
	}
	group, e := strconv.Atoi(f[2])
	if e != nil {
		return procStat{}, e
	}
	start, e := strconv.ParseUint(f[19], 10, 64)
	return procStat{parent, group, start}, e
}
func jobProcesses(root string, pid, pgid int) ([]procMember, bool, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, false, err
	}
	all := make(map[int]procMember)
	partial := false
	for _, entry := range entries {
		n, err := strconv.Atoi(entry.Name())
		if err != nil || !entry.IsDir() {
			continue
		}
		data, err := readFile(root, filepath.Join(entry.Name(), "stat"))
		if err != nil {
			partial = true
			continue
		}
		stat, err := parseProcStat(string(data))
		if err != nil {
			partial = true
			continue
		}
		all[n] = procMember{n, stat.parent, stat.pgrp, stat.start}
	}
	included := make(map[int]bool)
	for id, process := range all {
		if pgid > 0 && process.pgrp == pgid {
			included[id] = true
		}
	}
	if pid > 0 {
		included[pid] = true
	}
	changed := true
	for changed {
		changed = false
		for id, process := range all {
			if !included[id] && included[process.parent] {
				included[id] = true
				changed = true
			}
		}
	}
	out := make([]procMember, 0, len(included))
	for id := range included {
		if process, ok := all[id]; ok {
			out = append(out, process)
		}
	}
	if len(out) == 0 {
		return nil, partial, fmt.Errorf("no visible job processes")
	}
	sortMembers(out)
	return out, partial, nil
}
func sortMembers(a []procMember) {
	for i := 1; i < len(a); i++ {
		v := a[i]
		j := i - 1
		for j >= 0 && a[j].pid > v.pid {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}
func parseContextSwitches(text string) (uint64, uint64, error) {
	var v, n uint64
	hv, hn := false, false
	for _, line := range strings.Split(text, "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		if f[0] == "voluntary_ctxt_switches:" {
			x, e := strconv.ParseUint(f[1], 10, 64)
			if e != nil {
				return 0, 0, e
			}
			v = x
			hv = true
		}
		if f[0] == "nonvoluntary_ctxt_switches:" {
			x, e := strconv.ParseUint(f[1], 10, 64)
			if e != nil {
				return 0, 0, e
			}
			n = x
			hn = true
		}
	}
	if !hv || !hn {
		return 0, 0, fmt.Errorf("context switch counters missing")
	}
	return v, n, nil
}
