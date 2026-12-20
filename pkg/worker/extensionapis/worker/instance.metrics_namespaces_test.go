package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	worker "gpustack.ai/gpustack/api/worker/v1"
	"gpustack.ai/gpustack/pkg/devicemanager"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/scheme"
	"gpustack.ai/gpustack/pkg/utils/json"
)

// _metricsTestExternalDMNamespace holds a device manager deployed outside the chart, as the one
// an administrator runs for a node the chart's DaemonSets never schedule on.
const _metricsTestExternalDMNamespace = "gpustack-external-device-manager"

// serveSnapshot stands up a device manager answering with the test snapshot.
func serveSnapshot(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, devicemanager.MonitorSnapshotPath, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		bs, _ := json.Marshal(metricsTestSnapshot())
		_, _ = w.Write(bs)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// refuseSnapshot stands up a device manager whose snapshot must never be read.
func refuseSnapshot(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a device manager outside the configured namespaces was asked for %s", r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// dmPodIn returns a Ready device manager pod in the given namespace, served by srv.
func dmPodIn(t *testing.T, srv *httptest.Server, namespace string) core.Pod {
	t.Helper()
	pod := dmPodAt(t, srv)
	pod.Namespace = namespace
	return *pod
}

// TestInstanceMetricsHandler_DeviceManagerNamespaces pins where the accelerator section is read
// from: a device manager is trusted only in a namespace an administrator listed, because the
// device manager labels are all that mark one and any pod can carry them.
func TestInstanceMetricsHandler_DeviceManagerNamespaces(t *testing.T) {
	testCases := []struct {
		name       string
		namespaces []string
		// dmPods builds the device manager pods on the test node.
		dmPods func(t *testing.T) []core.Pod
		// failList names a namespace whose List fails.
		failList         string
		wantAccelerators bool
	}{
		{
			name: "by default only the system namespace is searched",
			dmPods: func(t *testing.T) []core.Pod {
				return []core.Pod{dmPodIn(t, refuseSnapshot(t), _metricsTestExternalDMNamespace)}
			},
		},
		{
			name:       "a listed namespace serves the node's accelerators",
			namespaces: []string{_metricsTestDMNamespace, _metricsTestExternalDMNamespace},
			dmPods: func(t *testing.T) []core.Pod {
				return []core.Pod{dmPodIn(t, serveSnapshot(t), _metricsTestExternalDMNamespace)}
			},
			wantAccelerators: true,
		},
		{
			name:       "a pod carrying the labels in an unlisted namespace is never read",
			namespaces: []string{_metricsTestDMNamespace, _metricsTestExternalDMNamespace},
			dmPods: func(t *testing.T) []core.Pod {
				return []core.Pod{dmPodIn(t, refuseSnapshot(t), _metricsTestNS)}
			},
		},
		{
			name:       "the earlier namespace is preferred",
			namespaces: []string{_metricsTestDMNamespace, _metricsTestExternalDMNamespace},
			dmPods: func(t *testing.T) []core.Pod {
				return []core.Pod{
					dmPodIn(t, serveSnapshot(t), _metricsTestDMNamespace),
					dmPodIn(t, refuseSnapshot(t), _metricsTestExternalDMNamespace),
				}
			},
			wantAccelerators: true,
		},
		{
			name:       "a namespace that cannot be listed costs only its own pods",
			namespaces: []string{_metricsTestDMNamespace, _metricsTestExternalDMNamespace},
			dmPods: func(t *testing.T) []core.Pod {
				return []core.Pod{dmPodIn(t, serveSnapshot(t), _metricsTestExternalDMNamespace)}
			},
			failList:         _metricsTestDMNamespace,
			wantAccelerators: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			serveSummary(t, metricsTestSummary(), nil)

			builder := ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).
				WithObjects(metricsTestInstance(), metricsTestPod()).
				WithIndex(&core.Pod{}, "spec.nodeName", func(obj ctrlcli.Object) []string {
					return []string{obj.(*core.Pod).Spec.NodeName}
				})
			dmPods := tc.dmPods(t)
			for i := range dmPods {
				builder = builder.WithObjects(&dmPods[i])
			}
			if tc.failList != "" {
				builder = builder.WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, cli ctrlcli.WithWatch, list ctrlcli.ObjectList, opts ...ctrlcli.ListOption) error {
						listOpts := &ctrlcli.ListOptions{}
						listOpts.ApplyOptions(opts)
						if listOpts.Namespace == tc.failList {
							return errors.New("forbidden")
						}
						return cli.List(ctx, list, opts...)
					},
				})
			}
			h := &InstanceMetricsHandler{APIReader: builder.Build(), DeviceManagerNamespaces: tc.namespaces}

			obj, err := h.OnGet(context.Background(), metricsTestKey(), ctrlcli.GetOptions{})
			require.NoError(t, err)

			sample := obj.(*worker.InstanceMetrics).Sample
			// The pod usage never depends on where the device manager lives.
			require.NotNil(t, sample.CPUUsedMilliCores)
			assert.Equal(t, uint64(500), *sample.CPUUsedMilliCores)
			if tc.wantAccelerators {
				require.Len(t, sample.Accelerators, 1)
				assert.Equal(t, "gpu-uuid-1", sample.Accelerators[0].ID)
			} else {
				assert.Empty(t, sample.Accelerators)
			}
		})
	}
}
