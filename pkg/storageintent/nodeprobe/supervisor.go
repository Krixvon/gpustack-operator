package nodeprobe

import (
	"context"
	"errors"
	"sync"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

const maxActiveProbes = 1000

var ErrFenceLifecycleBlocked = errors.New("node probe fence lifecycle blocked")

type runnerVersion struct {
	UID        string
	Generation int64
	Cluster    string
}

type managedRunner struct {
	version runnerVersion
	runner  *Runner
}

// Supervisor keeps one durable Runner state per current Probe in the single
// node-local DaemonSet Pod. It inventories at exact UTC minute boundaries so
// API watch loss cannot create catch-up executions or skip authority readback.
type Supervisor struct {
	identity Identity
	deps     Dependencies
	runners  map[string]managedRunner
}

func NewSupervisor(identity Identity, deps Dependencies) (*Supervisor, error) {
	if len(validation.IsDNS1123Label(identity.ReleaseNamespace)) != 0 || len(validation.IsDNS1123Subdomain(identity.PodName)) != 0 ||
		len(validation.IsDNS1123Subdomain(identity.NodeName)) != 0 || len(validation.IsDNS1123Subdomain(identity.ServiceAccountName)) != 0 ||
		!validText(identity.PodUID) || !validText(identity.NodeUID) || identity.ClusterPublicID != "" || deps.Clients == nil ||
		deps.PVT == nil || deps.Executor == nil || deps.Guard == nil || deps.Clock == nil {
		return nil, errUnavailable
	}
	return &Supervisor{identity: identity, deps: deps, runners: make(map[string]managedRunner)}, nil
}

func (s *Supervisor) Run(ctx context.Context, report func(string, Result)) error {
	if s == nil {
		return errUnavailable
	}
	for {
		now := s.deps.Clock.Now()
		if !validClock(now) {
			return errUnavailable
		}
		next := now.Truncate(time.Minute).Add(time.Minute)
		if err := s.deps.Clock.Wait(ctx, next.Sub(now)); err != nil {
			return err
		}
		cycle, cancel := context.WithTimeout(ctx, 55*time.Second)
		result := s.step(cycle, report)
		cancel()
		if result.Condition == NamespaceTainted {
			return ErrMountNamespaceTainted
		}
		if result.Condition == FenceLifecycleBlocked {
			return ErrFenceLifecycleBlocked
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (s *Supervisor) step(ctx context.Context, report func(string, Result)) Result {
	probes, err := s.inventory(ctx)
	if err != nil {
		return Result{Unavailable}
	}
	wanted := make(map[string]runnerVersion)
	for i := range probes {
		probe := &probes[i]
		if probe.Name == "" || probe.UID == "" || probe.Generation < 1 || probe.DeletionTimestamp != nil ||
			!targetsNode(probe.Spec.Targets, s.identity.NodeName, s.identity.NodeUID) {
			continue
		}
		wanted[probe.Name] = runnerVersion{UID: string(probe.UID), Generation: probe.Generation, Cluster: probe.Spec.ClusterPublicID}
	}
	for name := range s.runners {
		if _, keep := wanted[name]; !keep {
			delete(s.runners, name)
		}
	}
	for name, version := range wanted {
		current, found := s.runners[name]
		if found && current.version == version {
			continue
		}
		identity := s.identity
		identity.ClusterPublicID = version.Cluster
		runner, newErr := New(Config{Enabled: true, Identity: identity}, name, s.deps)
		if newErr != nil {
			delete(s.runners, name)
			continue
		}
		s.runners[name] = managedRunner{version: version, runner: runner}
	}

	type namedResult struct {
		name   string
		result Result
	}
	results := make(chan namedResult, len(s.runners))
	var wg sync.WaitGroup
	for name, managed := range s.runners {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- namedResult{name: name, result: managed.runner.Step(ctx)}
		}()
	}
	wg.Wait()
	close(results)
	result := Result{NotTargeted}
	for item := range results {
		if report != nil {
			report(item.name, item.result)
		}
		switch {
		case item.result.Condition == NamespaceTainted:
			result = item.result
		case item.result.Condition == FenceLifecycleBlocked && result.Condition != NamespaceTainted:
			result = item.result
		case result.Condition != NamespaceTainted && result.Condition != FenceLifecycleBlocked &&
			(item.result.Condition == Published || item.result.Condition == AlreadyObserved):
			result = item.result
		case result.Condition == NotTargeted:
			result = item.result
		}
	}
	return result
}

func (s *Supervisor) inventory(ctx context.Context) ([]storage.NFSReachabilityProbe, error) {
	result := make([]storage.NFSReachabilityProbe, 0)
	token, version := "", ""
	seen := make(map[string]bool)
	for page := 0; page < 100; page++ {
		list, err := s.deps.Clients.StorageIntentV1alpha1().NFSReachabilityProbes().List(ctx, meta.ListOptions{Limit: 200, Continue: token})
		if err != nil || list == nil || list.ResourceVersion == "" || len(list.Items) > 200 || len(result)+len(list.Items) > maxActiveProbes {
			return nil, errUnavailable
		}
		if page == 0 {
			version = list.ResourceVersion
		} else if version != list.ResourceVersion {
			return nil, errUnavailable
		}
		result = append(result, list.Items...)
		if list.Continue == "" {
			return result, nil
		}
		if len(list.Items) == 0 || seen[list.Continue] {
			return nil, errUnavailable
		}
		seen[list.Continue], token = true, list.Continue
	}
	return nil, errUnavailable
}

func targetsNode(targets []storage.NFSProbeTarget, name, uid string) bool {
	for i := range targets {
		if targets[i].NodeName == name && targets[i].NodeUID == uid {
			return true
		}
	}
	return false
}
