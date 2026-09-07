package nodeprobe

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
)

const identityLabel = "storage.gpustack.ai/node-public-id"

// Dependencies are trusted runtime adapters. Nil checker/guard/readback/clock
// leaves the runner unavailable. They are not tenant-supplied capabilities.
type Dependencies struct {
	Clients  kubernetes.Interface
	PVT      PVTReader
	Executor Executor
	Guard    TargetGuard
	Clock    Clock
}

// Runner owns bounded state for one Probe on one local node. The mutex protects
// this instance's pending object; TargetGuard supplies the separate distributed
// fence across Pod replacement and concurrent Probe generations.
type Runner struct {
	config       Config
	deps         Dependencies
	probeName    string
	mu           sync.Mutex
	attempted    bool
	lastInterval int64
	pending      *storage.NFSReachabilityObservation
}

func New(config Config, probeName string, deps Dependencies) (*Runner, error) {
	if !config.Enabled {
		return &Runner{config: config}, nil
	}
	id := config.Identity
	if len(validation.IsDNS1123Label(id.ReleaseNamespace)) != 0 || len(validation.IsDNS1123Subdomain(id.PodName)) != 0 ||
		len(validation.IsDNS1123Subdomain(id.NodeName)) != 0 || len(validation.IsDNS1123Subdomain(id.ServiceAccountName)) != 0 ||
		len(validation.IsDNS1123Subdomain(probeName)) != 0 || !validText(id.PodUID) || !validText(id.NodeUID) || !validText(id.ClusterPublicID) {
		return nil, errUnavailable
	}
	return &Runner{config: config, deps: deps, probeName: probeName}, nil
}

// Run waits for each next exact UTC minute before Step, without catch-up bursts.
// It never launches a goroutine for a checker that might ignore cancellation.
// A production checker must separately prove hard cancellation/cleanup bounds.
func (r *Runner) Run(ctx context.Context, report func(Result)) error {
	if !r.ready() {
		return errUnavailable
	}
	for {
		now := r.deps.Clock.Now()
		if !validClock(now) {
			return errUnavailable
		}
		next := now.Truncate(time.Minute).Add(time.Minute)
		if err := r.deps.Clock.Wait(ctx, next.Sub(now)); err != nil {
			return err
		}
		result := r.Step(ctx)
		if report != nil {
			report(result)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (r *Runner) ready() bool {
	return r != nil && r.config.Enabled && r.deps.Clients != nil && r.deps.PVT != nil &&
		r.deps.Executor != nil && r.deps.Guard != nil && r.deps.Clock != nil
}

// Step performs at most one execution per interval and one bounded publication
// attempt. It does not install resources, mutate intent, consume evidence, or
// turn checker unavailability into a successful/failing NFS measurement.
func (r *Runner) Step(ctx context.Context) Result {
	if r == nil || !r.config.Enabled {
		return Result{Disabled}
	}
	if !r.ready() || ctx.Err() != nil {
		return Result{Unavailable}
	}
	// One cadence is the transport attempt budget (including guard and API
	// requests), not a relaxation of the executor's separate ten-second bound.
	// Earlier caller deadlines win. Trusted adapters must honor cancellation.
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	initial, err := r.readAuthority(ctx)
	if err != nil {
		return Result{Unavailable}
	}
	if initial == nil {
		return Result{NotTargeted}
	}
	now := r.deps.Clock.Now()
	if !validClock(now) {
		return Result{Unavailable}
	}
	interval := now.Truncate(time.Minute).Format(time.RFC3339)
	if r.pending != nil {
		interval = r.pending.Spec.IntervalStartedAt
	}
	key := initial.key
	key.IntervalStartedAt = interval
	return r.deps.Guard.WithTarget(ctx, key, func(guarded context.Context) Result {
		current, err := r.readAuthority(guarded)
		if err != nil || !sameAuthority(initial, current) {
			return Result{AuthorityChanged}
		}
		return r.stepGuarded(guarded, current, key)
	})
}

func (r *Runner) stepGuarded(ctx context.Context, source *authority, key TargetKey) Result {
	now := r.deps.Clock.Now()
	if !validClock(now) || ctx.Err() != nil {
		return Result{Unavailable}
	}
	if r.pending != nil {
		pending := r.pending
		if !sameBinding(pending, source, r.config.Identity.ReleaseNamespace) || pending.Spec.IntervalStartedAt != key.IntervalStartedAt {
			r.pending = nil
			return Result{AuthorityChanged}
		}
		return r.publish(ctx, source, pending, now)
	}
	interval := now.Truncate(time.Minute)
	if interval.Format(time.RFC3339) != key.IntervalStartedAt {
		return Result{IntervalClosed}
	}
	name, err := observation.CanonicalName(string(source.probe.UID), source.probe.Generation, source.key.NodePublicID, interval.Format(time.RFC3339))
	if err != nil {
		return Result{Unavailable}
	}
	if existing, result := r.existing(ctx, name, source); result != "" {
		return Result{result}
	} else if existing != nil {
		return Result{AlreadyObserved}
	}
	if r.attempted && r.lastInterval == interval.Unix() {
		return Result{IntervalAttempted}
	}
	if condition := r.capacity(ctx, source.key); condition != "" {
		return Result{condition}
	}
	// API read latency is not NFS execution latency. Re-read the clock after
	// capacity checks, without moving this attempt into another bucket.
	started := r.deps.Clock.Now()
	if !validClock(started) || started.Before(now) || started.Truncate(time.Minute) != interval {
		return Result{IntervalClosed}
	}
	// Starting in the final ten seconds cannot leave a complete deadline inside
	// this observation bucket. Skip rather than mislabel next-bucket evidence.
	if !started.Add(10 * time.Second).Before(interval.Add(time.Minute)) {
		return Result{IntervalClosed}
	}
	r.attempted, r.lastInterval = true, interval.Unix()
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	outcome, checkErr := r.deps.Executor.Check(deadline, source.pvt.Endpoint)
	ended := r.deps.Clock.Now()
	deadlineErr := deadline.Err()
	cancel()
	if errors.Is(checkErr, ErrMountNamespaceTainted) {
		return Result{NamespaceTainted}
	}
	if ctx.Err() != nil {
		return Result{Unavailable}
	}
	if !validClock(ended) || ended.Before(started) || ended.Truncate(time.Minute) != interval {
		return Result{IntervalClosed}
	}
	if checkErr != nil && !errors.Is(checkErr, context.DeadlineExceeded) {
		return Result{Unavailable}
	}
	if errors.Is(checkErr, context.DeadlineExceeded) || errors.Is(deadlineErr, context.DeadlineExceeded) || ended.Sub(started) >= 10*time.Second {
		outcome = Timeout
	}
	if outcome != Success && outcome != Failure && outcome != Timeout {
		return Result{Unavailable}
	}
	fresh, err := r.readAuthority(ctx)
	if err != nil || !sameAuthority(source, fresh) {
		return Result{AuthorityChanged}
	}
	spec := expectedSpec(source)
	spec.IntervalStartedAt = interval.Format(time.RFC3339)
	spec.ObservedAt = ended.Format(time.RFC3339Nano)
	spec.Outcome = string(outcome)
	r.pending = &storage.NFSReachabilityObservation{
		TypeMeta:   meta.TypeMeta{APIVersion: storage.GroupVersion.String(), Kind: "NFSReachabilityObservation"},
		ObjectMeta: meta.ObjectMeta{Name: name, Namespace: r.config.Identity.ReleaseNamespace}, Spec: spec,
	}
	return r.publish(ctx, fresh, r.pending, ended)
}

func validClock(now time.Time) bool {
	_, offset := now.Zone()
	return !now.IsZero() && now.Year() >= 1 && now.Year() <= 9999 && offset == 0
}

type authority struct {
	probe  *storage.NFSReachabilityProbe
	target storage.NFSProbeTarget
	pvt    PVTReadback
	key    TargetKey
}

func (r *Runner) readAuthority(ctx context.Context) (*authority, error) {
	id := r.config.Identity
	probe, err := r.deps.Clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(ctx, r.probeName, meta.GetOptions{})
	if err != nil || probe == nil || probe.Name != r.probeName || probe.Namespace != "" || probe.UID == "" || probe.Generation < 1 ||
		probe.DeletionTimestamp != nil || probe.Spec.ContractVersion != 1 || probe.Spec.IntervalSeconds != 60 ||
		probe.Spec.TimeoutSeconds != 10 || probe.Spec.MaxOutstandingIntervals != 10 || probe.Spec.ClusterPublicID != id.ClusterPublicID ||
		!validText(probe.Spec.PolicyRef.PublicID) || probe.Spec.PolicyRef.Revision < 1 || !validText(probe.Spec.PersistentVolumeTypeRef.Name) {
		return nil, errUnavailable
	}
	var local *storage.NFSProbeTarget
	previous := ""
	names, uids := make(map[string]bool), make(map[string]bool)
	for _, target := range probe.Spec.Targets {
		if !validText(target.NodePublicID) || !validText(target.NodeName) || !validText(target.NodeUID) ||
			target.IdentityLabelValue != target.NodePublicID || target.NodePublicID <= previous || names[target.NodeName] || uids[target.NodeUID] {
			return nil, errUnavailable
		}
		previous, names[target.NodeName], uids[target.NodeUID] = target.NodePublicID, true, true
		if target.NodeName == id.NodeName && target.NodeUID == id.NodeUID {
			selected := target
			local = &selected
		}
	}
	if local == nil {
		return nil, nil
	}
	pod, err := r.deps.Clients.CoreV1().Pods(id.ReleaseNamespace).Get(ctx, id.PodName, meta.GetOptions{})
	if err != nil || pod == nil || pod.Name != id.PodName || pod.Namespace != id.ReleaseNamespace || string(pod.UID) != id.PodUID ||
		pod.Spec.NodeName != id.NodeName || pod.Spec.ServiceAccountName != id.ServiceAccountName || pod.DeletionTimestamp != nil {
		return nil, errUnavailable
	}
	node, err := r.deps.Clients.CoreV1().Nodes().Get(ctx, id.NodeName, meta.GetOptions{})
	if err != nil || node == nil || node.Name != id.NodeName || string(node.UID) != id.NodeUID || node.DeletionTimestamp != nil ||
		node.Labels[identityLabel] != local.NodePublicID {
		return nil, errUnavailable
	}
	pvt, err := r.deps.PVT.Read(ctx, probe.Spec.PersistentVolumeTypeRef.Name)
	if err != nil || pvt.Name != probe.Spec.PersistentVolumeTypeRef.Name || pvt.UID == "" || pvt.ResourceVersion == "" ||
		pvt.Fingerprint == "" || pvt.Fingerprint != probe.Spec.EndpointFingerprint {
		return nil, errUnavailable
	}
	return &authority{
		probe: probe, target: *local, pvt: pvt,
		key: TargetKey{
			ProbeName: probe.Name, ProbeUID: string(probe.UID), ProbeGeneration: probe.Generation,
			PolicyPublicID: probe.Spec.PolicyRef.PublicID, PolicyRevision: probe.Spec.PolicyRef.Revision,
			ClusterPublicID: id.ClusterPublicID, PersistentVolumeTypeRef: probe.Spec.PersistentVolumeTypeRef.Name,
			EndpointFingerprint: probe.Spec.EndpointFingerprint, NodePublicID: local.NodePublicID,
			NodeName: local.NodeName, NodeUID: local.NodeUID,
		},
	}, nil
}

func sameAuthority(a, b *authority) bool {
	return a != nil && b != nil && a.probe.UID == b.probe.UID && a.probe.Generation == b.probe.Generation &&
		reflect.DeepEqual(a.probe.Spec, b.probe.Spec) && a.target == b.target && reflect.DeepEqual(a.pvt, b.pvt)
}

func expectedSpec(source *authority) storage.NFSReachabilityObservationSpec {
	return storage.NFSReachabilityObservationSpec{
		ContractVersion: 1,
		ProbeRef:        storage.NFSProbeReference{Name: source.probe.Name, UID: string(source.probe.UID), Generation: source.probe.Generation},
		PolicyRef:       source.probe.Spec.PolicyRef, ClusterPublicID: source.probe.Spec.ClusterPublicID, EndpointFingerprint: source.pvt.Fingerprint,
		Node: storage.NFSObservedNode{PublicID: source.target.NodePublicID, Name: source.target.NodeName, UID: source.target.NodeUID},
	}
}

func sameBinding(obj *storage.NFSReachabilityObservation, source *authority, namespace string) bool {
	if obj == nil || obj.Namespace != namespace || obj.DeletionTimestamp != nil {
		return false
	}
	expected := expectedSpec(source)
	expected.IntervalStartedAt, expected.ObservedAt, expected.Outcome = obj.Spec.IntervalStartedAt, obj.Spec.ObservedAt, obj.Spec.Outcome
	return obj.Spec == expected
}
