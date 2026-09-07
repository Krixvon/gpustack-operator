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
)

type options struct {
	namespace, nodeName, kubeletRoot, journalDir string
	timeout                                      time.Duration
}

// NewCommand returns the dedicated node-local terminal producer command.
func NewCommand() *cobra.Command {
	o := &options{kubeletRoot: "/var/lib/kubelet", journalDir: "/var/lib/gpustack/storage-unmounter", timeout: 10 * time.Second}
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
	producer, err := New(Config{Namespace: o.namespace, NodeName: o.nodeName, Timeout: o.timeout}, client, host)
	if err != nil {
		return err
	}
	klog.InfoS("starting node-local storage unmounter", "namespace", o.namespace, "node", o.nodeName)
	err = producer.Run(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
