// Package nodeprobe publishes fenced node-local NFS reachability observations.
package nodeprobe

import (
	"context"
	"time"
)

// Identity must come from trusted runtime injection, never tenant parameters.
// Direct Pod/Node readback verifies it on every execution and publication.
type Identity struct {
	ReleaseNamespace   string
	ClusterPublicID    string
	PodName            string
	PodUID             string
	NodeName           string
	NodeUID            string
	ServiceAccountName string
}

// Config has no default enabling or identity-discovery fallback.
type Config struct {
	Enabled  bool
	Identity Identity
}

// TargetKey is the complete operation fence. Capacity intentionally groups a
// subset of these fields so replacing a Probe cannot bypass its backlog.
type TargetKey struct {
	ProbeName               string
	ProbeUID                string
	ProbeGeneration         int64
	PolicyPublicID          string
	PolicyRevision          int64
	ClusterPublicID         string
	PersistentVolumeTypeRef string
	EndpointFingerprint     string
	NodePublicID            string
	NodeName                string
	NodeUID                 string
	IntervalStartedAt       string
}

// TargetGuard must enforce cross-replica exclusion through the complete callback,
// including CREATE and readback, and fail closed on lost ownership.
type TargetGuard interface {
	WithTarget(context.Context, TargetKey, func(context.Context) Result) Result
}

// Executor performs the approved NFS operation on this local node and honors
// cancellation with bounded resource cleanup before returning. TCP connectivity
// or CSI liveness are not NFS success.
type Executor interface {
	Check(context.Context, Endpoint) (Outcome, error)
}

type Outcome string

const (
	Success Outcome = "success"
	Failure Outcome = "failure"
	Timeout Outcome = "timeout"
)

// Condition is safe to report; it never contains raw endpoint or API errors.
type Condition string

const (
	Disabled              Condition = "disabled"
	Unavailable           Condition = "unavailable"
	NotTargeted           Condition = "not_targeted"
	BacklogFull           Condition = "backlog_full"
	QuotaFull             Condition = "quota_full"
	AuthorityChanged      Condition = "authority_changed"
	IntervalClosed        Condition = "interval_closed"
	AlreadyObserved       Condition = "already_observed"
	IntervalAttempted     Condition = "interval_attempted"
	Published             Condition = "published"
	PublishFailed         Condition = "publish_failed"
	Conflict              Condition = "conflict"
	NamespaceTainted      Condition = "mount_namespace_tainted"
	FenceLifecycleBlocked Condition = "fence_lifecycle_blocked"
)

// Result is a transport condition, never usable proof or placement permission.
type Result struct{ Condition Condition }

// Clock supplies node UTC time, not API-server time. Admission independently
// checks API-owned creation time and skew. Wait supports aligned, cancelable runs.
type Clock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now().UTC() }

func (SystemClock) Wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
