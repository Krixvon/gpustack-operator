package nodeprobe

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	coordination "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
)

type keyedLock struct {
	mu   sync.Mutex
	refs int
}

// LeaseGuard serializes one exact interval target locally and across replacement
// probe Pods. The Lease is owned by the exact Pod UID, cannot be stolen on a
// client clock, and is deleted only after the callback and outer readback.
type LeaseGuard struct {
	Clients  kubernetes.Interface
	Identity Identity

	mu      sync.Mutex
	locks   map[string]*keyedLock
	started sync.Once
	ready   bool
}

const (
	probeFencePageSize   int64 = 200
	maxProbeFencePages   int   = 50
	maxProbeFenceObjects int   = 10_000
)

func FenceName(key TargetKey) (string, error) {
	name, err := probefence.Name(fenceKey(key))
	if err != nil {
		return "", errUnavailable
	}
	return name, nil
}

// Reconcile proves that every persisted probe fence is either still owned by a
// live other Pod or has been exactly removed. Production calls it synchronously
// before constructing the Supervisor; WithTarget retains the same once gate as
// a defensive invariant for non-command callers.
func (g *LeaseGuard) Reconcile(ctx context.Context) error {
	if g == nil || g.Clients == nil || ctx.Err() != nil || !g.validIdentity() || !g.processReady(ctx) {
		return ErrFenceLifecycleBlocked
	}
	return nil
}

func (g *LeaseGuard) WithTarget(ctx context.Context, key TargetKey, fn func(context.Context) Result) Result {
	if g == nil || g.Clients == nil || fn == nil || ctx.Err() != nil || !g.validIdentity() {
		return Result{Unavailable}
	}
	if g.Reconcile(ctx) != nil {
		return Result{FenceLifecycleBlocked}
	}
	name, err := FenceName(key)
	if err != nil {
		return Result{Unavailable}
	}
	lock := g.acquireLocal(name)
	lock.mu.Lock()
	defer func() {
		lock.mu.Unlock()
		g.releaseLocal(name, lock)
	}()

	lease, err := g.acquire(ctx, name, key)
	if err != nil {
		return Result{Unavailable}
	}
	result := fn(ctx)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	current, err := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace).Get(cleanup, name, meta.GetOptions{})
	if err != nil || !sameFence(lease, current) {
		return lifecycleFailure(result)
	}
	if !g.release(cleanup, lease) {
		return lifecycleFailure(result)
	}
	return result
}

func lifecycleFailure(result Result) Result {
	if result.Condition == NamespaceTainted {
		return result
	}
	return Result{FenceLifecycleBlocked}
}

func (g *LeaseGuard) processReady(ctx context.Context) bool {
	g.started.Do(func() {
		startup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		g.ready = g.reconcile(startup)
	})
	return g.ready
}

func (g *LeaseGuard) reconcile(ctx context.Context) bool {
	client := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace)
	version, token := "", ""
	seenTokens, seenNames := make(map[string]bool), make(map[string]bool)
	fences := make([]*coordination.Lease, 0)
	total := 0
	complete := false
	for page := 0; page < maxProbeFencePages; page++ {
		list, err := client.List(ctx, meta.ListOptions{Limit: probeFencePageSize, Continue: token})
		if err != nil || list == nil || list.ResourceVersion == "" || len(list.Items) > int(probeFencePageSize) {
			return false
		}
		if page == 0 {
			version = list.ResourceVersion
		} else if list.ResourceVersion != version {
			return false
		}
		total += len(list.Items)
		if total > maxProbeFenceObjects {
			return false
		}
		for index := range list.Items {
			lease := &list.Items[index]
			if lease.Namespace != g.Identity.ReleaseNamespace || lease.Name == "" || seenNames[lease.Name] {
				return false
			}
			seenNames[lease.Name] = true
			if strings.HasPrefix(lease.Name, "nfsprobe-") {
				fences = append(fences, lease.DeepCopy())
			}
		}
		if list.Continue == "" {
			complete = true
			break
		}
		if len(list.Items) == 0 || total == maxProbeFenceObjects || seenTokens[list.Continue] {
			return false
		}
		seenTokens[list.Continue], token = true, list.Continue
	}
	if !complete {
		return false
	}
	sort.Slice(fences, func(i, j int) bool { return fences[i].Name < fences[j].Name })
	for _, listed := range fences {
		key, owner, ok := probefence.StoredOwner(listed, g.Identity.ReleaseNamespace, g.Identity.ServiceAccountName)
		if !ok {
			return false
		}
		current, err := client.Get(ctx, listed.Name, meta.GetOptions{})
		currentKey, currentOwner, currentOK := probefence.StoredOwner(current, g.Identity.ReleaseNamespace, g.Identity.ServiceAccountName)
		if err != nil || !currentOK || currentKey != key || currentOwner != owner || !probefence.Same(listed, current) {
			return false
		}
		orphan, ownerLive := g.classifyOwner(ctx, key, owner)
		if !orphan && !ownerLive {
			return false
		}
		self := owner.PodName == g.Identity.PodName && owner.PodUID == g.Identity.PodUID &&
			owner.NodeName == g.Identity.NodeName && owner.NodeUID == g.Identity.NodeUID
		if ownerLive && !self {
			continue
		}
		if !g.release(ctx, current) {
			return false
		}
	}
	return true
}

func (g *LeaseGuard) classifyOwner(ctx context.Context, key probefence.Key, owner probefence.Owner) (orphan, live bool) {
	pod, err := g.Clients.CoreV1().Pods(owner.Namespace).Get(ctx, owner.PodName, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, false
	}
	if err != nil || pod == nil || pod.Name != owner.PodName || pod.Namespace != owner.Namespace {
		return false, false
	}
	if string(pod.UID) != owner.PodUID || pod.DeletionTimestamp != nil {
		return true, false
	}
	if pod.Spec.NodeName != owner.NodeName || pod.Spec.ServiceAccountName != owner.ServiceAccountName {
		return false, false
	}
	node, err := g.Clients.CoreV1().Nodes().Get(ctx, owner.NodeName, meta.GetOptions{})
	if err != nil || node == nil || node.Name != owner.NodeName || string(node.UID) != owner.NodeUID ||
		node.DeletionTimestamp != nil || node.Labels[identityLabel] != key.NodePublicID {
		return false, false
	}
	return false, true
}

func (g *LeaseGuard) release(ctx context.Context, lease *coordination.Lease) bool {
	if lease == nil || lease.Namespace != g.Identity.ReleaseNamespace || lease.UID == "" || lease.ResourceVersion == "" {
		return false
	}
	client := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace)
	options := meta.DeleteOptions{Preconditions: &meta.Preconditions{
		UID: ptr.To(lease.UID), ResourceVersion: ptr.To(lease.ResourceVersion),
	}}
	_ = client.Delete(ctx, lease.Name, options)
	_, getErr := client.Get(ctx, lease.Name, meta.GetOptions{})
	if apierrors.IsNotFound(getErr) {
		// NotFound resolves an ambiguous DELETE response without trusting it.
		return true
	}
	return false
}

func (g *LeaseGuard) validIdentity() bool {
	id := g.Identity
	return validText(id.ReleaseNamespace) && validText(id.PodName) && validText(id.PodUID) &&
		validText(id.NodeName) && validText(id.NodeUID) && validText(id.ServiceAccountName)
}

func (g *LeaseGuard) acquireLocal(name string) *keyedLock {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.locks == nil {
		g.locks = make(map[string]*keyedLock)
	}
	lock := g.locks[name]
	if lock == nil {
		lock = new(keyedLock)
		g.locks[name] = lock
	}
	lock.refs++
	return lock
}

func (g *LeaseGuard) releaseLocal(name string, lock *keyedLock) {
	g.mu.Lock()
	defer g.mu.Unlock()
	lock.refs--
	if lock.refs == 0 {
		delete(g.locks, name)
	}
}

func (g *LeaseGuard) acquire(ctx context.Context, name string, key TargetKey) (*coordination.Lease, error) {
	now := meta.NowMicro()
	owner := probefence.Owner{
		Namespace: g.Identity.ReleaseNamespace, PodName: g.Identity.PodName, PodUID: g.Identity.PodUID,
		NodeName: g.Identity.NodeName, NodeUID: g.Identity.NodeUID, ServiceAccountName: g.Identity.ServiceAccountName,
	}
	lease, err := probefence.NewLease(fenceKey(key), owner, now)
	if err != nil || lease.Name != name {
		return nil, errUnavailable
	}
	client := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace)
	created, err := client.Create(ctx, lease, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		created, err = client.Get(ctx, name, meta.GetOptions{})
		if err != nil || !probefence.MatchesStored(created, fenceKey(key), owner) {
			return nil, errUnavailable
		}
		next := created.DeepCopy()
		next.Spec.RenewTime = &now
		created, err = client.Update(ctx, next, meta.UpdateOptions{})
	}
	if err != nil || !probefence.MatchesStored(created, fenceKey(key), owner) {
		return nil, errUnavailable
	}
	return created.DeepCopy(), nil
}

func fenceKey(key TargetKey) probefence.Key {
	return probefence.Key{
		ProbeName: key.ProbeName, ProbeUID: key.ProbeUID, ProbeGeneration: key.ProbeGeneration,
		PolicyPublicID: key.PolicyPublicID, PolicyRevision: key.PolicyRevision, ClusterPublicID: key.ClusterPublicID,
		PersistentVolumeTypeRef: key.PersistentVolumeTypeRef, EndpointFingerprint: key.EndpointFingerprint,
		NodePublicID: key.NodePublicID, NodeName: key.NodeName, NodeUID: key.NodeUID, IntervalStartedAt: key.IntervalStartedAt,
	}
}

func sameFence(before, after *coordination.Lease) bool {
	return probefence.Same(before, after)
}
