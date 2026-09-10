package topologyidentity

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type commandOptions struct {
	backendURL, credentialFile, clusterPublicID string
	listen, certFile, keyFile, controllerUser   string
	interval                                    time.Duration
}

func (o *commandOptions) common(fs *pflag.FlagSet) {
	fs.StringVar(&o.backendURL, "backend-url", "", "trusted HTTPS Backend origin")
	fs.StringVar(&o.credentialFile, "backend-credential-file", "", "absolute dedicated Backend credential file")
	fs.StringVar(&o.clusterPublicID, "cluster-public-id", "", "exact Backend-owned cluster public identity")
}

func backendHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{Transport: transport, Timeout: 10 * time.Second}
}

func NewAdmissionCommand() *cobra.Command {
	o := &commandOptions{listen: ":9443"}
	c := &cobra.Command{
		Use:   "storage-topology-admission",
		Short: "validates immutable storage topology Node identity",
		RunE:  func(c *cobra.Command, _ []string) error { return o.runAdmission(c.Context()) },
	}
	o.common(c.Flags())
	c.Flags().StringVar(&o.listen, "listen", o.listen, "private admission HTTPS address")
	c.Flags().StringVar(&o.certFile, "tls-cert-file", "", "mounted admission TLS certificate")
	c.Flags().StringVar(&o.keyFile, "tls-key-file", "", "mounted admission TLS private key")
	c.Flags().StringVar(&o.controllerUser, "controller-username", "", "exact topology reconciler ServiceAccount username")
	return c
}

func (o *commandOptions) runAdmission(ctx context.Context) error {
	backend, err := NewBackendClient(o.backendURL, o.credentialFile, backendHTTPClient())
	if err != nil {
		return err
	}
	handler, err := NewAdmissionHandler(o.clusterPublicID, o.controllerUser, backend)
	if err != nil || o.certFile == "" || o.keyFile == "" {
		return errors.New("topology admission prerequisites unavailable")
	}
	mux := http.NewServeMux()
	mux.Handle(AdmissionWebhookPath, handler)
	server := &http.Server{Addr: o.listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServeTLS(o.certFile, o.keyFile) }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	case err := <-result:
		return err
	}
}

func NewReconcilerCommand() *cobra.Command {
	o := &commandOptions{interval: 15 * time.Second}
	c := &cobra.Command{
		Use:   "storage-topology-reconciler",
		Short: "reconciles Backend-owned storage topology Node identities",
		RunE:  func(c *cobra.Command, _ []string) error { return o.runReconciler(c.Context()) },
	}
	o.common(c.Flags())
	c.Flags().DurationVar(&o.interval, "interval", o.interval, "full restart-safe reconciliation interval")
	return c
}

func (o *commandOptions) runReconciler(ctx context.Context) error {
	if o.interval < time.Second || o.interval > time.Minute {
		return errors.New("topology reconciliation interval unavailable")
	}
	backend, err := NewBackendClient(o.backendURL, o.credentialFile, backendHTTPClient())
	if err != nil {
		return err
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster config: %w", err)
	}
	config.Timeout = 10 * time.Second
	clients, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}
	reconciler, err := NewReconciler(o.clusterPublicID, clients, backend)
	if err != nil {
		return err
	}
	for {
		if err := reconciler.Reconcile(ctx); err != nil {
			return err
		}
		timer := time.NewTimer(o.interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
