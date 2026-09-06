package manager

import (
	"context"
	"errors"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"gpustack.ai/gpustack/pkg/systemname"
)

// PodUIDLeaderIdentity comes from trusted Downward API Pod metadata and the
// configured operator ServiceAccount. This changes no manifests or defaults.
type PodUIDLeaderIdentity struct{ Namespace, PodName, PodUID, ServiceAccountName string }

func (c *Config) podUIDLeaderLock(ctx context.Context) (resourcelock.Interface, error) {
	i := c.PodUIDLeaderIdentity
	if i == nil || !c.KubeLeaderElection || c.LoopbackKubeClient == nil || c.LoopbackKubeHTTPClient == nil || i.Namespace != systemname.NamespaceName ||
		len(validation.IsDNS1123Subdomain(i.PodName)) != 0 || i.PodUID == "" || len(validation.IsDNS1123Subdomain(i.ServiceAccountName)) != 0 ||
		len(validation.IsDNS1123Subdomain(c.KubeLeaderElectionID)) != 0 || c.KubeLeaderRenewTimeout <= 0 {
		return nil, errors.New("pod-bound leader identity unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pod, err := c.LoopbackKubeClient.CoreV1().Pods(i.Namespace).Get(ctx, i.PodName, meta.GetOptions{})
	if err != nil || pod == nil || pod.Name != i.PodName || pod.Namespace != i.Namespace || string(pod.UID) != i.PodUID ||
		pod.DeletionTimestamp != nil || pod.Spec.ServiceAccountName != i.ServiceAccountName {
		return nil, errors.New("pod-bound leader identity readback mismatch")
	}
	config := rest.AddUserAgent(rest.CopyConfig(&c.LoopbackKubeRestConfig), "leader-election")
	client := *c.LoopbackKubeHTTPClient
	client.Timeout = max(c.KubeLeaderRenewTimeout/2, time.Second)
	coordination, err := coordinationclient.NewForConfigAndClient(config, &client)
	if err != nil {
		return nil, errors.New("pod-bound leader client unavailable")
	}
	return &resourcelock.LeaseLock{
		LeaseMeta: meta.ObjectMeta{Namespace: i.Namespace, Name: c.KubeLeaderElectionID}, Client: coordination,
		LockConfig: resourcelock.ResourceLockConfig{Identity: i.PodUID},
	}, nil
}
