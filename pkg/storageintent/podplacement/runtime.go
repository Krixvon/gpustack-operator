package podplacement

import (
	"context"
	"math"
	"strconv"
	"sync"

	core "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
)

type requestState struct {
	epoch, blockedEpoch int64
	blocked             bool
	count               int
	drained             chan struct{}
	stopVersion         uint64
}

// Runtime is the concrete reconciler gate and OperatorAcknowledger drainer.
// The mutex only drains this actual leader process's requests, not distributed
// authority. That comes from the enforced Pod-bound leader and placement Lease.
type Runtime struct {
	clients kubernetes.Interface
	reader  *placementread.Reader
	fence   *placementlease.DirectFenceObserver
	podUID  string
	mu      sync.Mutex
	states  map[string]*requestState
}

func NewRuntime(enabled bool,
	clients kubernetes.Interface,
	reader *placementread.Reader,
	fence *placementlease.DirectFenceObserver,
	podUID string) (*Runtime,
	error,
) {
	if !enabled {
		return nil, nil
	}
	if clients == nil || reader == nil || fence == nil || !opaque(podUID) {
		return nil, errUnavailable
	}
	return &Runtime{clients: clients, reader: reader, fence: fence, podUID: podUID, states: make(map[string]*requestState)}, nil
}

// RequiresNFS reads the actual retained PV/PVT. An unavailable classification
// never takes the non-NFS bypass. No tenant label or absent mapping selects it.
func (r *Runtime) RequiresNFS(ctx context.Context, inst *workercore.Instance) (bool, error) {
	if inst.Spec.Volume.Persistent == nil {
		return false, nil
	}
	pv, err := r.clients.WorkerV1().InstancePersistentVolumes(inst.Namespace).Get(ctx, inst.Spec.Volume.Persistent.Name, meta.GetOptions{})
	if err != nil || pv == nil || pv.DeletionTimestamp != nil || pv.Spec.Type == nil || *pv.Spec.Type == "" {
		return false, errUnavailable
	}
	pvt, err := r.clients.WorkerV1().InstancePersistentVolumeTypes().Get(ctx, *pv.Spec.Type, meta.GetOptions{})
	if err != nil || pvt == nil || pvt.DeletionTimestamp != nil {
		return false, errUnavailable
	}
	if pvt.Spec.NFS != nil && pvt.Spec.S3 == nil {
		return true, nil
	}
	if pvt.Spec.NFS == nil && pvt.Spec.S3 != nil {
		return false, nil
	}
	return false, errUnavailable
}

// Create is called at the reconciler's sole real Pod CREATE site, including
// recreation after deletion and requeued work. No actual API call escapes its
// counter: completion happens only AFTER the client returns, even on errors.
func (r *Runtime) Create(ctx context.Context, inst *workercore.Instance, pod *core.Pod, create func(context.Context, *core.Pod) error) error {
	if r == nil || inst == nil || pod == nil || create == nil {
		return errUnavailable
	}
	nfs, err := r.RequiresNFS(ctx, inst)
	if err != nil {
		return err
	}
	if !nfs {
		return create(ctx, pod)
	}
	c, err := r.reader.Resolve(ctx, inst.Namespace, inst.Name, string(inst.UID))
	if err != nil || c.Instance.ResourceVersion != inst.ResourceVersion || !apiequality.Semantic.DeepEqual(c.Instance.Spec, inst.Spec) {
		return errUnavailable
	}
	f, err := r.fence.ReadOperatorFence(ctx, c.Binding.InstancePublicID)
	if err != nil || string(f.LeaderPod.UID) != r.podUID || f.PublicationGeneration != c.Binding.PublicationGeneration {
		return errUnavailable
	}
	e, err := strconv.ParseInt(f.Lease.Annotations[placementlease.EpochKey], 10, 64)
	if err != nil || e < 1 {
		return errUnavailable
	}
	if err = preparePod(pod, c, f); err != nil {
		return err
	}
	done, err := r.begin(c.Binding.InstancePublicID, e)
	if err != nil {
		return err
	}
	defer done()
	// Revalidate after joining the in-flight set; drain can now safely wait us.
	latest, err := r.fence.ReadOperatorFence(ctx, c.Binding.InstancePublicID)
	if err != nil || latest.Lease.UID != f.Lease.UID || latest.Lease.ResourceVersion != f.Lease.ResourceVersion || ctx.Err() != nil {
		return errUnavailable
	}
	return create(ctx, pod)
}

func (r *Runtime) begin(id string, epoch int64) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.states[id]
	if s == nil {
		s = &requestState{}
		r.states[id] = s
	}
	if epoch < s.epoch || (s.blocked && epoch <= s.blockedEpoch) {
		return nil, errUnavailable
	}
	if s.count == 0 {
		s.drained = make(chan struct{})
	}
	s.epoch = epoch
	s.blocked = false
	s.count++
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			s.count--
			if s.count == 0 {
				close(s.drained)
			}
		})
	}, nil
}

func (r *Runtime) StopAndDrain(ctx context.Context, id string) error {
	if r == nil {
		return errUnavailable
	}
	// First stop unconditionally, including callers in authority preflight.
	r.mu.Lock()
	s := r.states[id]
	if s == nil {
		s = &requestState{}
		r.states[id] = s
	}
	s.blocked = true
	s.blockedEpoch = math.MaxInt64
	s.stopVersion++
	stopVersion := s.stopVersion
	wait := s.drained
	count := s.count
	r.mu.Unlock()
	name, err := placementname.CanonicalName(id)
	if err != nil {
		return errUnavailable
	}
	// Reader's current snapshot gives the configured release namespace, not a
	// tenant parameter. It may be unavailable during Pending, so use the same
	// observer's trusted namespace accessor instead of requiring Active here.
	lease, err := r.clients.CoordinationV1().Leases(r.fence.Namespace()).Get(ctx, name, meta.GetOptions{})
	if err != nil || lease == nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "backend-publisher/"+id {
		return errUnavailable
	}
	q, err := placementlease.ParseRequestAnnotations(lease.Annotations)
	if err != nil {
		return errUnavailable
	}
	if count > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.count != 0 || s.stopVersion != stopVersion {
		return errUnavailable
	}
	s.blockedEpoch = q.FenceEpoch
	return nil
}

var _ placementlease.PodRequestDrainer = (*Runtime)(nil)
