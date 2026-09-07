package nodeprobe

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"sync"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
)

const (
	fenceNameDomain = "storage.gpustack.ai/NFSProbeFence/v1\x00"
	fenceAnnotation = "storage.gpustack.ai/probe-fence-digest"
)

type keyedLock struct {
	mu   sync.Mutex
	refs int
}

// LeaseGuard serializes one policy/cluster/public-node target locally and
// across replacement probe Pods. The Lease is owned by the exact Pod UID and
// is deliberately not stealable on client-supplied wall-clock expiry; garbage
// collection of the old Pod is the fail-closed handoff.
type LeaseGuard struct {
	Clients  kubernetes.Interface
	Identity Identity

	mu    sync.Mutex
	locks map[string]*keyedLock
}

func FenceName(key TargetKey) (string, error) {
	wire, digest, err := fenceWire(key)
	if err != nil || wire == nil {
		return "", errUnavailable
	}
	return "nfsprobe-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest)), nil
}

func fenceWire(key TargetKey) ([]byte, []byte, error) {
	if !validText(key.PolicyPublicID) || !validText(key.ClusterPublicID) || !validText(key.NodePublicID) {
		return nil, nil, errUnavailable
	}
	wire, err := json.Marshal([]string{key.PolicyPublicID, key.ClusterPublicID, key.NodePublicID})
	if err != nil {
		return nil, nil, errUnavailable
	}
	sum := sha256.Sum256(append([]byte(fenceNameDomain), wire...))
	return wire, sum[:], nil
}

func (g *LeaseGuard) WithTarget(ctx context.Context, key TargetKey, fn func(context.Context) Result) Result {
	if g == nil || g.Clients == nil || fn == nil || ctx.Err() != nil || !g.validIdentity() {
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
	current, err := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace).Get(ctx, name, meta.GetOptions{})
	if err != nil || !sameFence(lease, current) {
		return Result{Unavailable}
	}
	return result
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
	_, digest, err := fenceWire(key)
	if err != nil {
		return nil, errUnavailable
	}
	now := meta.NowMicro()
	lease := &coordination.Lease{
		ObjectMeta: meta.ObjectMeta{
			Name: name, Namespace: g.Identity.ReleaseNamespace,
			Annotations: map[string]string{fenceAnnotation: "sha256:" + hex.EncodeToString(digest)},
			OwnerReferences: []meta.OwnerReference{{
				APIVersion: core.SchemeGroupVersion.String(), Kind: "Pod", Name: g.Identity.PodName,
				UID: types.UID(g.Identity.PodUID), Controller: ptr.To(true),
			}},
		},
		Spec: coordination.LeaseSpec{
			HolderIdentity: ptr.To("storage-probe/" + g.Identity.PodUID), LeaseDurationSeconds: ptr.To(int32(65)),
			AcquireTime: &now, RenewTime: &now, LeaseTransitions: ptr.To(int32(0)),
		},
	}
	client := g.Clients.CoordinationV1().Leases(g.Identity.ReleaseNamespace)
	created, err := client.Create(ctx, lease, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		created, err = client.Get(ctx, name, meta.GetOptions{})
		if err != nil || !g.validFence(created, name, digest) {
			return nil, errUnavailable
		}
		next := created.DeepCopy()
		next.Spec.RenewTime = &now
		created, err = client.Update(ctx, next, meta.UpdateOptions{})
	}
	if err != nil || !g.validFence(created, name, digest) {
		return nil, errUnavailable
	}
	return created.DeepCopy(), nil
}

func (g *LeaseGuard) validFence(lease *coordination.Lease, name string, digest []byte) bool {
	id := g.Identity
	return lease != nil && lease.Name == name && lease.Namespace == id.ReleaseNamespace && lease.UID != "" && lease.ResourceVersion != "" &&
		lease.DeletionTimestamp == nil && lease.GenerateName == "" && len(lease.Finalizers) == 0 && len(lease.Labels) == 0 &&
		reflect.DeepEqual(lease.Annotations, map[string]string{fenceAnnotation: "sha256:" + hex.EncodeToString(digest)}) &&
		reflect.DeepEqual(lease.OwnerReferences, []meta.OwnerReference{{
			APIVersion: core.SchemeGroupVersion.String(), Kind: "Pod", Name: id.PodName,
			UID: types.UID(id.PodUID), Controller: ptr.To(true),
		}}) && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == "storage-probe/"+id.PodUID &&
		lease.Spec.LeaseDurationSeconds != nil && *lease.Spec.LeaseDurationSeconds == 65 && lease.Spec.AcquireTime != nil &&
		lease.Spec.RenewTime != nil && lease.Spec.LeaseTransitions != nil &&
		*lease.Spec.LeaseTransitions == 0 && lease.Spec.Strategy == nil && lease.Spec.PreferredHolder == nil
}

func sameFence(before, after *coordination.Lease) bool {
	return before != nil && after != nil && before.Name == after.Name && before.Namespace == after.Namespace && before.UID == after.UID &&
		before.ResourceVersion == after.ResourceVersion && before.DeletionTimestamp == nil && after.DeletionTimestamp == nil &&
		reflect.DeepEqual(before.Annotations, after.Annotations) && reflect.DeepEqual(before.OwnerReferences, after.OwnerReferences) &&
		reflect.DeepEqual(before.Spec, after.Spec)
}
