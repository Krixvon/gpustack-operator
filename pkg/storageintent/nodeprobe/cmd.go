package nodeprobe

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	klog "k8s.io/klog/v2"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
)

type options struct {
	namespace, podName, podUID, nodeName, root string
}

type processSupervisor interface {
	Run(context.Context, func(string, Result)) error
}

type startupReconciler interface {
	Reconcile(context.Context) error
}

// NewCommand returns the independently credentialed node-local NFS probe.
func NewCommand() *cobra.Command {
	o := &options{root: "/run/gpustack/storage-probe"}
	c := &cobra.Command{
		Use:   "storage-node-probe",
		Short: "publishes fenced node-local NFS reachability observations",
		RunE:  func(c *cobra.Command, _ []string) error { return o.run(c.Context()) },
	}
	o.flags(c.Flags())
	return c
}

func (o *options) flags(fs *pflag.FlagSet) {
	fs.StringVar(&o.namespace, "namespace", "", "release namespace containing observations and probe fences")
	fs.StringVar(&o.podName, "pod-name", "", "trusted downward-API Pod name")
	fs.StringVar(&o.podUID, "pod-uid", "", "trusted downward-API Pod UID")
	fs.StringVar(&o.nodeName, "node-name", "", "trusted downward-API Node name")
	fs.StringVar(&o.root, "mount-root", o.root, "private ephemeral NFS probe mount root")
}

func (o *options) run(ctx context.Context) error {
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster config: %w", err)
	}
	config.Timeout = 10 * time.Second
	clients, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}
	pod, err := clients.CoreV1().Pods(o.namespace).Get(ctx, o.podName, meta.GetOptions{})
	if err != nil || pod == nil || pod.Namespace != o.namespace || pod.Name != o.podName || string(pod.UID) != o.podUID ||
		pod.ResourceVersion == "" || pod.DeletionTimestamp != nil || pod.Spec.NodeName != o.nodeName || pod.Spec.ServiceAccountName == "" {
		return errUnavailable
	}
	node, err := clients.CoreV1().Nodes().Get(ctx, o.nodeName, meta.GetOptions{})
	if err != nil || node == nil || node.Name != o.nodeName || node.UID == "" || node.ResourceVersion == "" || node.DeletionTimestamp != nil {
		return errUnavailable
	}
	identity := Identity{
		ReleaseNamespace: o.namespace, PodName: o.podName, PodUID: o.podUID, NodeName: o.nodeName,
		NodeUID: string(node.UID), ServiceAccountName: pod.Spec.ServiceAccountName,
	}
	guard := &LeaseGuard{Clients: clients, Identity: identity}
	return startProbeProcess(ctx, guard, func() (processSupervisor, error) {
		executor, executorErr := NewMountExecutor(o.root)
		if executorErr != nil {
			return nil, executorErr
		}
		deps := Dependencies{
			Clients: clients, PVT: WorkerPVTReader{Client: clients.WorkerV1()}, Executor: executor,
			Guard: guard, Clock: SystemClock{},
		}
		supervisor, supervisorErr := NewSupervisor(identity, deps)
		if supervisorErr == nil {
			klog.InfoS("starting node-local NFS probe", "namespace", o.namespace, "node", o.nodeName)
		}
		return supervisor, supervisorErr
	}, func(probe string, result Result) {
		klog.V(2).InfoS("node-local NFS probe interval", "probe", probe, "condition", result.Condition)
	})
}

func startProbeProcess(
	ctx context.Context,
	guard startupReconciler,
	build func() (processSupervisor, error),
	report func(string, Result),
) error {
	if guard == nil || build == nil || guard.Reconcile(ctx) != nil {
		return ErrFenceLifecycleBlocked
	}
	supervisor, err := build()
	if err != nil {
		return err
	}
	if supervisor == nil {
		return errUnavailable
	}
	err = supervisor.Run(ctx, report)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
