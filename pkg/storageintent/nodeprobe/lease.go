package nodeprobe

import (
	"context"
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

	mu             sync.Mutex
	locks          map[string]*keyedLock
	pendingCleanup map[string]*coordination.Lease
	cleanupMu      sync.Mutex
}

func FenceName(key TargetKey) (string, error) {
	name, err := probefence.Name(fenceKey(key))
	if err != nil {
		return "", errUnavailable
	}
	return name, nil
}

func (g *LeaseGuard) WithTarget(ctx context.Context, key TargetKey, fn func(context.Context) Result) Result {
	if g == nil || g.Clients == nil || fn == nil || ctx.Err() != nil || !g.validIdentity() {
		return Result{Unavailable}
	}
	if !g.cleanupPending(ctx) {
		return Result{Unavailable}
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
		g.rememberCleanup(lease)
		return preserveTaint(result)
	}
	if !g.release(cleanup, lease) {
		g.rememberCleanup(lease)
		return preserveTaint(result)
	}
	return result
}

func preserveTaint(result Result) Result {
	if result.Condition == NamespaceTainted {
		return result
	}
	return Result{Unavailable}
}

func (g *LeaseGuard) cleanupPending(ctx context.Context) bool {
	g.cleanupMu.Lock()
	defer g.cleanupMu.Unlock()
	g.mu.Lock()
	pending := make([]*coordination.Lease, 0, len(g.pendingCleanup))
	for _, lease := range g.pendingCleanup {
		pending = append(pending, lease.DeepCopy())
	}
	g.mu.Unlock()
	if len(pending) == 0 {
		return true
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, lease := range pending {
		if !g.release(cleanup, lease) {
			return false
		}
		g.mu.Lock()
		delete(g.pendingCleanup, lease.Name)
		g.mu.Unlock()
	}
	return true
}

func (g *LeaseGuard) rememberCleanup(lease *coordination.Lease) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pendingCleanup == nil {
		g.pendingCleanup = make(map[string]*coordination.Lease)
	}
	g.pendingCleanup[lease.Name] = lease.DeepCopy()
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
