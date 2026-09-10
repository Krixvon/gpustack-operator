package placementlease

import (
	"context"
	"math"
	"sync"
	"time"

	auth "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
)

// LeaderConfig is runtime-owned and must use the manager's existing election
// name, namespace and configured duration, with the opt-in Pod UID lock enabled.
type LeaderConfig struct {
	Namespace, Name                           string
	OperatorNamespace, OperatorServiceAccount string
	Duration                                  time.Duration
}

// LeaderObserver owns its clocks and observations. No external receipt, claimed
// timestamp or Ready bool can register leadership. Run must be started by trusted
// runtime before enabling admission; a cold or interrupted observer fails closed.
type LeaderObserver struct {
	config                           LeaderConfig
	clients                          kubernetes.Interface
	mu                               sync.Mutex
	now                              func() time.Time
	lease                            *coordination.Lease
	first, last, started, freshUntil time.Time
}

func NewLeaderObserver(c LeaderConfig, clients kubernetes.Interface) (*LeaderObserver, error) {
	if clients == nil || len(validation.IsDNS1123Label(c.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(c.Name)) != 0 ||
		len(validation.IsDNS1123Label(c.OperatorNamespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(c.OperatorServiceAccount)) != 0 ||
		c.Duration < 3*time.Second ||

		c.Duration > math.MaxInt32*time.Second || c.Duration%time.Second != 0 {
		return nil, errUnavailable
	}
	return &LeaderObserver{config: c, clients: clients, now: time.Now}, nil
}

func (o *LeaderObserver) reset() {
	o.lease = nil
	o.first = time.Time{}
	o.last = time.Time{}
	o.freshUntil = time.Time{}
}

// Observe performs one direct most-current read. Serializing reads prevents a
// slower older GET from replacing a newer observation. API errors erase evidence.
func (o *LeaderObserver) Observe(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	start := o.now()
	l, err := o.clients.CoordinationV1().Leases(o.config.Namespace).Get(ctx, o.config.Name, meta.GetOptions{})
	end := o.now()
	if err != nil || l == nil || l.Name != o.config.Name || l.Namespace != o.config.Namespace || l.UID == "" || l.ResourceVersion == "" ||
		l.DeletionTimestamp != nil || end.Sub(start) > o.config.Duration/3 {
		o.reset()
		return errUnavailable
	}
	if o.lease == nil || start.Sub(o.last) > o.config.Duration/3 || l.UID != o.lease.UID || holder(l) != holder(o.lease) {
		o.reset()
		o.first = end
	} else if l.ResourceVersion != o.lease.ResourceVersion {
		// A renewal occurred after the previous GET started. That start is a
		// conservative lower bound, unlike either client's renewTime wall clock.
		if l.Spec.RenewTime != nil && o.lease.Spec.RenewTime != nil && l.Spec.RenewTime.After(o.lease.Spec.RenewTime.Time) &&
			duration(l) == o.config.Duration && holder(l) != "" {
			o.freshUntil = o.started.Add(o.config.Duration)
		} else {
			o.freshUntil = time.Time{}
		}
		o.first = end
	}
	o.lease = l.DeepCopy()
	o.last = end
	o.started = start
	return nil
}

// Run polls outside request handling; webhook requests never sleep for a lease.
func (o *LeaderObserver) Run(ctx context.Context) error {
	ticker := time.NewTicker(o.config.Duration / 4)
	defer ticker.Stop()
	for {
		readCtx, cancel := context.WithTimeout(ctx, o.config.Duration/4)
		_ = o.Observe(readCtx)
		cancel()
		select {
		case <-ctx.Done():
			o.mu.Lock()
			o.reset()
			o.mu.Unlock()
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func holder(l *coordination.Lease) string {
	if l == nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

func duration(l *coordination.Lease) time.Duration {
	if l.Spec.LeaseDurationSeconds == nil {
		return 0
	}
	return time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
}

func (o *LeaderObserver) permitsTakeover(current *coordination.Lease) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.now()
	return o.lease != nil && current.UID == o.lease.UID && current.ResourceVersion == o.lease.ResourceVersion && holder(current) == holder(o.lease) &&
		now.Sub(o.last) <= o.config.Duration/3 && now.Sub(o.first) >= max(o.config.Duration, duration(current))
}

// Current directly checks the observed record again and resolves the leader Pod
// from a bounded release-namespace list, then GETs that exact name/UID. The list
// is needed because a UID is not a GET name; missing existing read permission
// returns unavailable and this package never adds RBAC.
func (o *LeaderObserver) Current(ctx context.Context) (*coordination.Lease, *core.Pod, error) {
	if err := o.Observe(ctx); err != nil {
		return nil, nil, err
	}
	o.mu.Lock()
	if o.lease == nil || !o.now().Before(o.freshUntil) {
		o.mu.Unlock()
		return nil, nil, errUnavailable
	}
	l := o.lease.DeepCopy()
	o.mu.Unlock()
	pods, err := o.clients.CoreV1().Pods(o.config.OperatorNamespace).List(ctx, meta.ListOptions{Limit: 100})
	if err != nil || pods == nil || pods.Continue != "" {
		return nil, nil, errUnavailable
	}
	var name string
	for _, p := range pods.Items {
		if string(p.UID) == holder(l) {
			if name != "" {
				return nil, nil, errUnavailable
			}
			name = p.Name
		}
	}
	if name == "" {
		return nil, nil, errUnavailable
	}
	p, err := o.readPod(ctx, name, holder(l))
	if err != nil {
		return nil, nil, err
	}
	latest, err := o.clients.CoordinationV1().Leases(o.config.Namespace).Get(ctx, o.config.Name, meta.GetOptions{})
	if err != nil || latest == nil || latest.UID != l.UID || latest.ResourceVersion != l.ResourceVersion {
		return nil, nil, errUnavailable
	}
	o.mu.Lock()
	fresh := o.now().Before(o.freshUntil)
	o.mu.Unlock()
	if !fresh {
		return nil, nil, errUnavailable
	}
	return latest, p, nil
}

func (o *LeaderObserver) readPod(ctx context.Context, name, uid string) (*core.Pod, error) {
	p, err := o.clients.CoreV1().Pods(o.config.OperatorNamespace).Get(ctx, name, meta.GetOptions{})
	if err != nil || p == nil || p.Namespace != o.config.OperatorNamespace || p.Name != name || string(p.UID) != uid ||
		p.DeletionTimestamp != nil || p.Spec.ServiceAccountName != o.config.OperatorServiceAccount {
		return nil, errUnavailable
	}
	return p, nil
}

func (o *LeaderObserver) boundPod(ctx context.Context, user auth.UserInfo) (*core.Pod, error) {
	if user.Username != "system:serviceaccount:"+o.config.OperatorNamespace+":"+o.config.OperatorServiceAccount {
		return nil, errUnavailable
	}
	names, uids := user.Extra[serviceaccount.PodNameKey], user.Extra[serviceaccount.PodUIDKey]
	if len(names) != 1 || len(uids) != 1 || names[0] == "" || uids[0] == "" {
		return nil, errUnavailable
	}
	return o.readPod(ctx, names[0], uids[0])
}
