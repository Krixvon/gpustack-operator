package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	kmeta "k8s.io/apimachinery/pkg/api/meta"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/endpoints/handlers"
	"k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/client-go/rest"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/extensionapi"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/scheme"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	"gpustack.ai/gpustack/pkg/system"
)

// This transport exists only in the test binary. The token is a task-local
// fixture credential supplied by the real Python authentication test, never a
// credential issuer, production provider or ambient platform token lookup.
type joinIntegrationBearerTransport struct {
	base  http.RoundTripper
	token string
}

func (t joinIntegrationBearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	authenticated := req.Clone(req.Context())
	authenticated.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(authenticated)
}

func joinIntegrationLoopback(value string) bool {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		u.Path != "" || u.RawPath != "" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	return ip != nil && ip.IsLoopback() && u.Port() != ""
}

// TestInstanceJoinPythonIntegration is an opt-in local HTTP harness, not a
// standalone positive test. Python owns actual PG/auth/runtime/Kubernetes-peer
// fixtures and the handoff assertions. It forwards ONLY aggregated v1 Instance
// GET to this server; raw v1alpha1/storage/Node/PV/PVT stay on the same peer.
// The Go handler obtains publication through the actual HTTPBackendReader.
// No fixture constructs StoragePlacement and no storage fake is used here.
//
// Readiness: stdout KRIXVON_INSTANCE_JOIN_READY=<loopback URL>.
// Lifetime: parent keeps stdin open during assertions, then closes it. Parent
// must bound process lifetime with -test.timeout and terminate on cancellation.
// Missing environment produces SKIP and is explicitly not handoff evidence.
func TestInstanceJoinPythonIntegration(t *testing.T) {
	backendURL := os.Getenv("KRIXVON_INSTANCE_JOIN_BACKEND_URL")
	if backendURL == "" {
		t.Skip("requires real Python auth/PG/peer handoff fixture; skip is not integration evidence")
	}
	peerURL := os.Getenv("KRIXVON_INSTANCE_JOIN_PEER_URL")
	token := os.Getenv("KRIXVON_INSTANCE_JOIN_TOKEN")
	peerToken := os.Getenv("KRIXVON_INSTANCE_JOIN_PEER_TOKEN")
	release := os.Getenv("KRIXVON_INSTANCE_JOIN_RELEASE_NAMESPACE")
	var expected placementread.CurrentInstanceBinding
	if !joinIntegrationLoopback(backendURL) || !joinIntegrationLoopback(peerURL) || token == "" ||
		len(validation.IsDNS1123Label(release)) != 0 ||
		json.Unmarshal([]byte(os.Getenv("KRIXVON_INSTANCE_JOIN_BINDING")), &expected) != nil ||
		len(validation.IsDNS1123Label(expected.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(expected.Name)) != 0 ||
		expected.InstancePublicID == "" || expected.UID == "" || expected.ResourceVersion == "" {
		t.Fatal("invalid or incomplete task-local join configuration")
	}
	backend, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{
		Enabled: true, BaseURL: backendURL, AllowLoopbackHTTP: true,
		Client: &http.Client{Transport: joinIntegrationBearerTransport{base: http.DefaultTransport, token: token}},
	})
	if err != nil {
		t.Fatal("task-local Backend reader construction failed")
	}
	peerConfig := &rest.Config{
		Host: peerURL, BearerToken: peerToken, Timeout: 4 * time.Second,
		ContentConfig: rest.ContentConfig{ContentType: "application/json", AcceptContentTypes: "application/json"},
		QPS:           100, Burst: 100,
	}
	clients, err := kubernetes.NewForConfig(peerConfig)
	if err != nil {
		t.Fatal("task-local typed peer client construction failed")
	}
	reader, err := placementread.NewReader(clients, backend, release)
	if err != nil {
		t.Fatal("actual placement Reader construction failed")
	}
	// Only the exact raw GVR is required for registry GET. A fixed mapper avoids
	// introducing discovery/informer servers into this bounded integration test.
	mapper := kmeta.NewDefaultRESTMapper([]schema.GroupVersion{workercore.SchemeGroupVersion})
	mapper.AddSpecific(workercore.SchemeGroupVersion.WithKind("Instance"),
		workercore.SchemeGroupVersion.WithResource("instances"),
		workercore.SchemeGroupVersion.WithResource("instance"), kmeta.RESTScopeNamespace)
	direct, err := ctrlcli.NewWithWatch(peerConfig, ctrlcli.Options{Scheme: scheme.Scheme, Mapper: mapper})
	if err != nil {
		t.Fatal("actual direct registry peer client construction failed")
	}
	// Upstream decoration reads display settings through a once-only global.
	// An empty settings-only fake prevents unrelated external calls; every
	// Instance/storage/proof read above uses the real Python HTTP peer instead.
	system.LoopbackKubeClient.Configure(fake.NewSimpleClientset())
	h := &InstanceHandler{ObjectInfo: &worker.Instance{}, Placement: reader}
	h.CurdOperations = extensionapi.WithCurdProxy[
		*worker.Instance, *worker.InstanceList, *workercore.Instance, *workercore.InstanceList,
	](nil, h, direct, direct)
	scope := &handlers.RequestScope{
		Namer:          handlers.ContextBasedNaming{Namer: kmeta.NewAccessor()},
		Serializer:     serializer.NewCodecFactory(scheme.Scheme),
		ParameterCodec: scheme.ParameterCodec,
		Creater:        scheme.Scheme, Convertor: scheme.Scheme, UnsafeConvertor: scheme.Scheme,
		Defaulter: scheme.Scheme, Typer: scheme.Scheme,
		Resource: worker.SchemeGroupVersion.WithResource("instances"), Kind: worker.SchemeGroupVersion.WithKind("Instance"),
		MetaGroupVersion: meta.SchemeGroupVersion, HubGroupVersion: worker.SchemeGroupVersion,
		MaxRequestBodyBytes: 65536,
	}
	get := handlers.GetResource(h, scope)
	var calls atomic.Int32
	path := "/apis/worker.gpustack.ai/v1/namespaces/" + expected.Namespace + "/instances/" + expected.Name
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != path || (r.URL.RawQuery != "" && r.URL.RawQuery != "resourceVersion=") {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		ctx := request.WithRequestInfo(audit.WithAuditContext(r.Context()), &request.RequestInfo{
			IsResourceRequest: true, Verb: "get", APIPrefix: "apis", APIGroup: worker.SchemeGroupVersion.Group,
			APIVersion: "v1", Resource: "instances", Namespace: expected.Namespace, Name: expected.Name,
		})
		ctx = request.WithNamespace(ctx, expected.Namespace)
		get(w, r.WithContext(ctx))
	}))
	defer server.Close()
	// No credential, binding body or upstream endpoint is printed.
	fmt.Println("KRIXVON_INSTANCE_JOIN_READY=" + server.URL)
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		close(done)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("parent did not close join harness stdin before its safety deadline")
	}
	if calls.Load() == 0 {
		t.Fatal("no actual v1 Instance GET reached this harness; startup is not join evidence")
	}
}
