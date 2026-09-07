package worker

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/client-go/dynamic"

	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	"gpustack.ai/gpustack/pkg/storageintent/podplacement"
	"gpustack.ai/gpustack/pkg/storageintent/terminaladmission"
	"gpustack.ai/gpustack/pkg/worker/controllers"
	workercontroller "gpustack.ai/gpustack/pkg/worker/controllers/worker"
	"gpustack.ai/gpustack/pkg/worker/extensionapis"
)

// StoragePlacementConfig is a programmatic, default-off configuration seam.
// Backend must be the authenticated, server-bound reader implementation; there
// is intentionally no DTO registration, HTTP endpoint, token or CLI enable flag.
// Instances selects names to observe from trusted runtime lifecycle tracking;
// selecting an identity is not authority and does not add a cluster-wide LIST.
type StoragePlacementConfig struct {
	Enabled               bool
	Backend               placementread.BackendReader
	BackendServiceAccount placementadmission.ServiceAccount
	ReceiptServiceAccount terminaladmission.ServiceAccount
	TerminalClient        dynamic.Interface
	Instances             func() []string
}

type storagePlacementRuntime struct {
	reader    *placementread.Reader
	leader    *placementlease.LeaderObserver
	fence     *placementlease.DirectFenceObserver
	gate      *podplacement.Runtime
	ack       *placementlease.OperatorAcknowledger
	leases    *placementlease.Handler
	pods      *podplacement.Handler
	snapshots *placementadmission.Handler
	terminals *terminaladmission.Handler
	instances func() []string
	podUID    string
}

func newStoragePlacementRuntime(c *StoragePlacementConfig, m *manager.Config) (*storagePlacementRuntime, error) {
	if c == nil || !c.Enabled {
		return nil, nil
	}
	if m == nil || m.PodUIDLeaderIdentity == nil || !m.KubeLeaderElection || c.Backend == nil || c.Instances == nil {
		return nil, errors.New("storage placement runtime prerequisites unavailable")
	}
	i := m.PodUIDLeaderIdentity
	reader, err := placementread.NewReader(m.LoopbackKubeClient, c.Backend, i.Namespace)
	if err != nil {
		return nil, err
	}
	leader,
		err := placementlease.NewLeaderObserver(placementlease.LeaderConfig{
		Namespace:              i.Namespace,
		Name:                   m.KubeLeaderElectionID,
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
		Namespace:       i.Namespace,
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
		Enabled:               true,
		ReleaseNamespace:      i.Namespace,
		BackendServiceAccount: c.BackendServiceAccount,
		OperatorServiceAccount: placementadmission.ServiceAccount{
			Namespace: i.Namespace,
			Name:      i.ServiceAccountName,
		},
	},
		placementadmission.Dependencies{
			Clients: m.LoopbackKubeClient,
			Backend: c.Backend,
			Fence:   fence,
		})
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
		ReleaseNamespace: i.Namespace,
		BackendServiceAccount: terminaladmission.ServiceAccount{
			Namespace: c.BackendServiceAccount.Namespace,
			Name:      c.BackendServiceAccount.Name,
		},
		ReceiptServiceAccount: c.ReceiptServiceAccount,
		OperatorServiceAccount: terminaladmission.ServiceAccount{
			Namespace: i.Namespace,
			Name:      i.ServiceAccountName,
		},
	}, terminaladmission.Dependencies{
		Clients:  m.LoopbackKubeClient,
		Carriers: carrierClient,
		Backend:  c.Backend,
		Fence:    fence,
	})
	if err != nil {
		return nil, err
	}
	return &storagePlacementRuntime{
		reader: reader, leader: leader, fence: fence, gate: gate, ack: ack,
		leases: leases, pods: pods, snapshots: snapshots, terminals: terminals,
		instances: c.Instances, podUID: i.PodUID,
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
	mu.Handle(placementlease.WebhookPath, s.leases.HTTPWebhook())
	mu.Handle(podplacement.WebhookPath, s.pods.HTTPWebhook())
	mu.Handle(placementadmission.WebhookPath, s.snapshots.HTTPWebhook())
	mu.Handle(terminaladmission.WebhookPath, s.terminals.HTTPWebhook())
	return nil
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
		for _, id := range s.instances() {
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
