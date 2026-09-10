package terminalproducer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"k8s.io/client-go/rest"
	klog "k8s.io/klog/v2"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
)

type options struct {
	namespace, nodeName, kubeletRoot, journalDir        string
	leaderLeaseName, operatorNamespace, operatorAccount string
	timeout, leaderLeaseDuration                        time.Duration
}

// NewCommand returns the dedicated node-local terminal producer command.
func NewCommand() *cobra.Command {
	o := &options{
		kubeletRoot:         "/var/lib/kubelet",
		journalDir:          "/var/lib/gpustack/storage-unmounter",
		timeout:             10 * time.Second,
		leaderLeaseDuration: 15 * time.Second,
	}
	c := &cobra.Command{
		Use:   "storage-unmounter",
		Short: "publishes fenced node-local NFS unmount receipts",
		RunE:  func(c *cobra.Command, _ []string) error { return o.run(c.Context()) },
	}
	o.flags(c.Flags())
	return c
}

func (o *options) flags(fs *pflag.FlagSet) {
	fs.StringVar(&o.namespace, "namespace", "", "release namespace containing detach intents")
	fs.StringVar(&o.nodeName, "node-name", "", "trusted downward-API node name")
	fs.StringVar(&o.kubeletRoot, "kubelet-root", o.kubeletRoot, "absolute host kubelet root")
	fs.StringVar(&o.journalDir, "journal-dir", o.journalDir, "absolute durable node-local journal directory")
	fs.DurationVar(&o.timeout, "operation-timeout", o.timeout, "whole reconciliation deadline (maximum 10s)")
	fs.StringVar(&o.leaderLeaseName, "leader-lease-name", "", "exact operator leader-election Lease name")
	fs.DurationVar(&o.leaderLeaseDuration, "leader-lease-duration", o.leaderLeaseDuration, "exact operator leader-election Lease duration")
	fs.StringVar(&o.operatorNamespace, "operator-namespace", "", "namespace containing operator leader Pods")
	fs.StringVar(&o.operatorAccount, "operator-service-account", "", "operator leader ServiceAccount name")
}

func (o *options) run(ctx context.Context) error {
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster config: %w", err)
	}
	config.Timeout = o.timeout
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}
	host, err := NewHost(o.kubeletRoot, o.journalDir)
	if err != nil {
		return err
	}
	leader, err := placementlease.NewLeaderObserver(placementlease.LeaderConfig{
		Namespace: o.namespace, Name: o.leaderLeaseName, OperatorNamespace: o.operatorNamespace,
		OperatorServiceAccount: o.operatorAccount, Duration: o.leaderLeaseDuration,
	}, client)
	if err != nil {
		return err
	}
	fence, err := placementlease.NewDirectFenceObserver(client, leader)
	if err != nil {
		return err
	}
	producer, err := New(Config{Namespace: o.namespace, NodeName: o.nodeName, Timeout: o.timeout}, client, host, fence)
	if err != nil {
		return err
	}
	klog.InfoS("starting node-local storage unmounter", "namespace", o.namespace, "node", o.nodeName)
	child, cancel := context.WithCancel(ctx)
	results := make(chan error, 2)
	go func() { results <- leader.Run(child) }()
	go func() { results <- producer.Run(child) }()
	err = <-results
	cancel()
	<-results
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
