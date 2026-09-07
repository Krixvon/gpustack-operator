package worker

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	"gpustack.ai/gpustack/pkg/storageintent/podplacement"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
	"gpustack.ai/gpustack/pkg/storageintent/terminaladmission"
	"gpustack.ai/gpustack/pkg/worker/controllers"
	workercontroller "gpustack.ai/gpustack/pkg/worker/controllers/worker"
	"gpustack.ai/gpustack/pkg/worker/extensionapis"
)

// StoragePlacementConfig is a default-off process bootstrap seam. Backend must
// be the authenticated server-bound reader implementation. Instances is only a
// test override; production discovers candidate identities from exact current
// publisher Leases, and selection itself grants no authority.
type StoragePlacementConfig struct {
	Enabled                bool
	ReleaseNamespace       string
	Backend                placementread.BackendReader
	BackendServiceAccount  placementadmission.ServiceAccount
	ProbeServiceAccount    observation.ServiceAccount
	ReceiptServiceAccount  terminaladmission.ServiceAccount
	OperatorServiceAccount placementadmission.ServiceAccount
	TerminalClient         dynamic.Interface
	Instances              func() []string
}

type storagePlacementRuntime struct {
	reader       *placementread.Reader
	leader       *placementlease.LeaderObserver
	fence        *placementlease.DirectFenceObserver
	gate         *podplacement.Runtime
	ack          *placementlease.OperatorAcknowledger
	leases       *placementlease.Handler
	pods         *podplacement.Handler
	snapshots    *placementadmission.Handler
	observations *observation.Handler
	probeLeases  *probefence.Handler
	terminals    *terminaladmission.Handler
	instances    func(context.Context) ([]string, error)
	podUID       string
}

func newStoragePlacementRuntime(c *StoragePlacementConfig, m *manager.Config) (*storagePlacementRuntime, error) {
	if c == nil || !c.Enabled {
		return nil, nil
	}
	if m == nil || m.PodUIDLeaderIdentity == nil || !m.KubeLeaderElection || c.Backend == nil || c.ReleaseNamespace == "" ||
		m.KubeLeaderNamespace != c.ReleaseNamespace {
		return nil, errors.New("storage placement runtime prerequisites unavailable")
	}
	i := m.PodUIDLeaderIdentity
	if i.Namespace != c.OperatorServiceAccount.Namespace || i.ServiceAccountName != c.OperatorServiceAccount.Name {
		return nil, errors.New("storage placement operator identity mismatch")
	}
	reader, err := placementread.NewReader(m.LoopbackKubeClient, c.Backend, c.ReleaseNamespace)
	if err != nil {
		return nil, err
	}
	leader,
		err := placementlease.NewLeaderObserver(placementlease.LeaderConfig{
		Namespace:              c.ReleaseNamespace,
		Name:                   m.KubeLeaderElectionID,
		OperatorNamespace:      c.OperatorServiceAccount.Namespace,
		OperatorServiceAccount: i.ServiceAccountName,
		Duration:               m.KubeLeaderLease,
	},
		m.LoopbackKubeClient)
	if err != nil {
		return nil, err
	}
	fence, err := placementlease.NewDirectFenceObserver(m.LoopbackKubeClient, leader)
	if err != nil {
		return nil, err
	}
	gate, err := podplacement.NewRuntime(true, m.LoopbackKubeClient, reader, fence, i.PodUID)
	if err != nil {
		return nil, err
	}
	ack, err := placementlease.NewOperatorAcknowledger(m.LoopbackKubeClient, leader, fence, i.PodName, i.PodUID, gate)
	if err != nil {
		return nil, err
	}
	leases,
		err := placementlease.NewHandler(placementlease.Config{
		Enabled:         true,
		Namespace:       c.ReleaseNamespace,
		BackendUsername: "system:serviceaccount:" + c.BackendServiceAccount.Namespace + ":" + c.BackendServiceAccount.Name,
	},
		placementlease.Dependencies{
			Clients:   m.LoopbackKubeClient,
			Leader:    leader,
			Backend:   c.Backend,
			Publisher: fence,
			Instances: reader,
			Operator:  fence,
		})
	if err != nil {
		return nil, err
	}
	pods, err := podplacement.NewHandler(true, gate)
	if err != nil {
		return nil, err
	}
	snapshots,
		err := placementadmission.NewHandler(placementadmission.Config{
		Enabled:                true,
		ReleaseNamespace:       c.ReleaseNamespace,
		BackendServiceAccount:  c.BackendServiceAccount,
		OperatorServiceAccount: c.OperatorServiceAccount,
	},
		placementadmission.Dependencies{
			Clients: m.LoopbackKubeClient,
			Backend: c.Backend,
			Fence:   fence,
		})
	if err != nil {
		return nil, err
	}
	observations, err := observation.NewHandler(observation.Config{
		Enabled: true, ReleaseNamespace: c.ReleaseNamespace,
		ProbeServiceAccount: c.ProbeServiceAccount,
		BackendServiceAccount: observation.ServiceAccount{
			Namespace: c.BackendServiceAccount.Namespace, Name: c.BackendServiceAccount.Name,
		},
	}, m.LoopbackKubeClient)
	if err != nil {
		return nil, err
	}
	probeLeases, err := probefence.NewHandler(probefence.Config{
		Enabled: true, ReleaseNamespace: c.ReleaseNamespace, ProbeServiceAccount: c.ProbeServiceAccount.Name,
	}, m.LoopbackKubeClient)
	if err != nil {
		return nil, err
	}
	carrierClient := c.TerminalClient
	if carrierClient == nil {
		if m.LoopbackKubeHTTPClient == nil {
			return nil, errors.New("storage terminal carrier client unavailable")
		}
		carrierClient, err = dynamic.NewForConfigAndClient(&m.LoopbackKubeRestConfig, m.LoopbackKubeHTTPClient)
		if err != nil {
			return nil, err
		}
	}
	terminals, err := terminaladmission.NewHandler(terminaladmission.Config{
		Enabled:          true,
		ReleaseNamespace: c.ReleaseNamespace,
		BackendServiceAccount: terminaladmission.ServiceAccount{
			Namespace: c.BackendServiceAccount.Namespace,
			Name:      c.BackendServiceAccount.Name,
		},
		ReceiptServiceAccount:  c.ReceiptServiceAccount,
		OperatorServiceAccount: terminaladmission.ServiceAccount(c.OperatorServiceAccount),
	}, terminaladmission.Dependencies{
		Clients:  m.LoopbackKubeClient,
		Carriers: carrierClient,
		Backend:  c.Backend,
		Fence:    fence,
	})
	if err != nil {
		return nil, err
	}
	instances := func(ctx context.Context) ([]string, error) {
		return currentPublisherInstances(ctx, m.LoopbackKubeClient, c.ReleaseNamespace)
	}
	if c.Instances != nil {
		instances = func(context.Context) ([]string, error) { return c.Instances(), nil }
	}
	return &storagePlacementRuntime{
		reader: reader, leader: leader, fence: fence, gate: gate, ack: ack,
		leases: leases, pods: pods, snapshots: snapshots, observations: observations, probeLeases: probeLeases, terminals: terminals,
		instances: instances, podUID: i.PodUID,
	}, nil
}

// wire connects the actual singleton reconciler and APIService handler before
// either starts. It registers in-process handlers only, never installs webhook
// configurations or changes RBAC. Authenticated transport/enforcement are
// explicit deployment prerequisites, not asserted by these constructors.
func (s *storagePlacementRuntime) wire(w *Worker) error {
	if s == nil {
		return nil
	}
	r := controllers.Get[*workercontroller.InstanceReconciler]()
	if r == nil {
		return errors.New("actual Instance reconciler unavailable")
	}
	r.StoragePlacement = s.gate
	extensionapis.ConfigureStoragePlacement(s.reader)
	mu := w.APIServer.Handler.NonGoRestfulMux
	for path, handler := range s.webhookHandlers() {
		mu.Handle(path, handler)
	}
	return nil
}

// webhookHandlers is the single endpoint inventory used by production wiring.
// Keeping it explicit also lets composition tests prove that a constructed
// runtime reaches every handler without starting an API server or cluster.
func (s *storagePlacementRuntime) webhookHandlers() map[string]http.Handler {
	if s == nil {
		return nil
	}
	return map[string]http.Handler{
		placementlease.WebhookPath:     s.leases.HTTPWebhook(),
		podplacement.WebhookPath:       s.pods.HTTPWebhook(),
		placementadmission.WebhookPath: s.snapshots.HTTPWebhook(),
		observation.WebhookPath:        s.observations.HTTPWebhook(),
		probefence.WebhookPath:         s.probeLeases.HTTPWebhook(),
		terminaladmission.WebhookPath:  s.terminals.HTTPWebhook(),
	}
}

// run is a real lifecycle driver, not an empty drainer. All replicas observe;
// only the current Pod-bound leader may acknowledge or renew. Lost observation
// continuity keeps creates denied until a fresh Backend epoch and handoff.
func (s *storagePlacementRuntime) run(ctx context.Context) error {
	if s == nil {
		return nil
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	type jobState struct {
		busy    bool
		renewed time.Time
	}
	jobs := make(map[string]*jobState)
	var mu sync.Mutex
	var workers sync.WaitGroup
	defer workers.Wait()
	slots := make(chan struct{}, 16)
	for {
		instances, err := s.instances(ctx)
		if err != nil {
			instances = nil
		}
		for _, id := range instances {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			mu.Lock()
			job := jobs[id]
			if job == nil {
				job = &jobState{}
				jobs[id] = job
			}
			if job.busy {
				mu.Unlock()
				continue
			}
			select {
			case slots <- struct{}{}:
			default:
				mu.Unlock()
				continue
			}
			job.busy = true
			mu.Unlock()
			workers.Add(1)
			go func(id string, job *jobState) {
				defer workers.Done()
				defer func() { <-slots; mu.Lock(); job.busy = false; mu.Unlock() }()
				if s.fence.Observe(ctx, id) != nil {
					return
				}
				if current, err := s.fence.ReadOperatorFence(ctx, id); err == nil {
					if string(current.LeaderPod.UID) == s.podUID && time.Since(job.renewed) >= 8*time.Second {
						if s.fence.RenewOperator(ctx, id, s.podUID) == nil {
							job.renewed = time.Now()
						}
					}
					return
				}
				job.renewed = time.Time{}
				_ = s.ack.Acknowledge(ctx, id)
			}(id, job)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func currentPublisherInstances(ctx context.Context, clients kubernetes.Interface, namespace string) ([]string, error) {
	if clients == nil || namespace == "" {
		return nil, errors.New("storage placement instance inventory unavailable")
	}
	ids := make(map[string]bool)
	version, token := "", ""
	seen := make(map[string]bool)
	for page := 0; page < 100; page++ {
		list, err := clients.CoordinationV1().Leases(namespace).List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || list.ResourceVersion == "" || len(list.Items) > 200 {
			return nil, errors.New("storage placement instance inventory unavailable")
		}
		if page == 0 {
			version = list.ResourceVersion
		} else if list.ResourceVersion != version {
			return nil, errors.New("storage placement instance inventory changed")
		}
		for i := range list.Items {
			lease := &list.Items[i]
			if lease.Spec.HolderIdentity == nil || !strings.HasPrefix(*lease.Spec.HolderIdentity, "backend-publisher/") {
				continue
			}
			id := strings.TrimPrefix(*lease.Spec.HolderIdentity, "backend-publisher/")
			name, err := placementname.CanonicalName(id)
			if err != nil || name != lease.Name || lease.Namespace != namespace || lease.UID == "" ||
				lease.ResourceVersion == "" || lease.DeletionTimestamp != nil {
				return nil, errors.New("storage placement instance inventory invalid")
			}
			ids[id] = true
			if len(ids) > 1000 {
				return nil, errors.New("storage placement instance inventory exceeded")
			}
		}
		if list.Continue == "" {
			result := make([]string, 0, len(ids))
			for id := range ids {
				result = append(result, id)
			}
			sort.Strings(result)
			return result, nil
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return nil, errors.New("storage placement instance inventory unavailable")
		}
		seen[list.Continue], token = true, list.Continue
	}
	return nil, errors.New("storage placement instance inventory exceeded")
}
