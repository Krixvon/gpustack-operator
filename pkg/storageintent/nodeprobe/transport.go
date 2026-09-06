package nodeprobe

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
)

const quotaResource corev1.ResourceName = "count/nfsreachabilityobservations.storage.gpustack.ai"

func (r *Runner) capacity(ctx context.Context, key TargetKey) Condition {
	namespace := r.config.Identity.ReleaseNamespace
	quotas, err := r.deps.Clients.CoreV1().ResourceQuotas(namespace).List(ctx, meta.ListOptions{Limit: 100})
	if err != nil || quotas == nil || quotas.Continue != "" || len(quotas.Items) > 100 {
		return Unavailable
	}
	ready := false
	limit := resource.MustParse("10000")
	for _, quota := range quotas.Items {
		hard, found := quota.Spec.Hard[quotaResource]
		status, statusFound := quota.Status.Hard[quotaResource]
		used, usedFound := quota.Status.Used[quotaResource]
		if found && statusFound && usedFound && hard.Cmp(limit) == 0 && status.Cmp(limit) == 0 &&
			len(quota.Spec.Scopes) == 0 && quota.Spec.ScopeSelector == nil && quota.DeletionTimestamp == nil {
			if used.Cmp(limit) >= 0 {
				return QuotaFull
			}
			ready = true
		}
	}
	if !ready {
		return Unavailable
	}
	var token, version string
	seenTokens := make(map[string]bool)
	total, outstanding := 0, 0
	for page := 0; page <= 100; page++ {
		objects, err := r.deps.Clients.StorageIntentV1alpha1().NFSReachabilityObservations(namespace).List(ctx,
			meta.ListOptions{Limit: 100, Continue: token})
		if err != nil || objects == nil || len(objects.Items) > 100 {
			return Unavailable
		}
		if page == 0 {
			version = objects.ResourceVersion
		} else if version == "" || objects.ResourceVersion != version {
			return Unavailable
		}
		total += len(objects.Items)
		if total >= 10000 {
			return QuotaFull
		}
		for _, obj := range objects.Items {
			if obj.Namespace != namespace {
				return Unavailable
			}
			// Include old Probe UID/generation/revision and terminating objects:
			// only Backend consumption/deletion releases an outstanding slot.
			if obj.Spec.PolicyRef.PublicID == key.PolicyPublicID && obj.Spec.ClusterPublicID == key.ClusterPublicID &&
				obj.Spec.Node.PublicID == key.NodePublicID {
				outstanding++
			}
		}
		if outstanding >= 10 {
			return BacklogFull
		}
		if objects.Continue == "" {
			return ""
		}
		if len(objects.Items) == 0 || seenTokens[objects.Continue] {
			return Unavailable
		}
		seenTokens[objects.Continue], token = true, objects.Continue
	}
	return Unavailable
}

func (r *Runner) existing(ctx context.Context, name string, source *authority) (*storage.NFSReachabilityObservation, Condition) {
	obj, err := r.deps.Clients.StorageIntentV1alpha1().NFSReachabilityObservations(r.config.Identity.ReleaseNamespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ""
	}
	if err != nil {
		return nil, Unavailable
	}
	if !sameBinding(obj, source, r.config.Identity.ReleaseNamespace) || obj.Name != name || obj.UID == "" ||
		(obj.Spec.Outcome != string(Success) && obj.Spec.Outcome != string(Failure) && obj.Spec.Outcome != string(Timeout)) {
		return nil, Conflict
	}
	canonical, err := observation.CanonicalName(obj.Spec.ProbeRef.UID, obj.Spec.ProbeRef.Generation, obj.Spec.Node.PublicID, obj.Spec.IntervalStartedAt)
	if err != nil || canonical != name {
		return nil, Conflict
	}
	observed, err := time.Parse(time.RFC3339Nano, obj.Spec.ObservedAt)
	_, offset := observed.Zone()
	if err != nil || offset != 0 || observed.UTC().Truncate(time.Minute).Format(time.RFC3339) != obj.Spec.IntervalStartedAt {
		return nil, Conflict
	}
	return obj, ""
}

func (r *Runner) publish(ctx context.Context, source *authority, pending *storage.NFSReachabilityObservation, now time.Time) Result {
	// Resolve an earlier ambiguous CREATE before consuming another slot or
	// executing another measurement. Never replace a different stored payload.
	existing, condition := r.existing(ctx, pending.Name, source)
	if condition != "" {
		return Result{condition}
	}
	if existing != nil {
		if existing.Spec != pending.Spec {
			return Result{Conflict}
		}
		r.pending = nil
		return Result{AlreadyObserved}
	}
	interval, err := time.Parse(time.RFC3339, pending.Spec.IntervalStartedAt)
	current := now.Truncate(time.Minute)
	if err != nil || interval.After(current) || current.Unix()-interval.Unix() > 9*60 {
		r.pending = nil
		return Result{IntervalClosed}
	}
	if condition := r.capacity(ctx, source.key); condition != "" {
		return Result{condition}
	}
	fresh, err := r.readAuthority(ctx)
	if err != nil || !sameAuthority(source, fresh) {
		r.pending = nil
		return Result{AuthorityChanged}
	}
	client := r.deps.Clients.StorageIntentV1alpha1().NFSReachabilityObservations(r.config.Identity.ReleaseNamespace)
	created, err := client.Create(ctx, pending.DeepCopy(), meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		stored, condition := r.existing(ctx, pending.Name, source)
		if condition != "" {
			return Result{condition}
		}
		if stored == nil || stored.Spec != pending.Spec {
			return Result{Conflict}
		}
		r.pending = nil
		return Result{AlreadyObserved}
	}
	if err != nil {
		return Result{PublishFailed}
	}
	if created == nil || created.UID == "" || created.Name != pending.Name || created.Namespace != pending.Namespace || created.Spec != pending.Spec {
		return Result{Conflict}
	}
	stored, condition := r.existing(ctx, pending.Name, source)
	if condition != "" {
		return Result{condition}
	}
	if stored == nil || stored.UID != created.UID || stored.Spec != pending.Spec {
		return Result{Conflict}
	}
	r.pending = nil
	return Result{Published}
}
