package observation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	admreg "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
)

const otherIdentity = "other"

func fixtureConfig() Config {
	return Config{
		Enabled: true, ReleaseNamespace: "release-a",
		ProbeServiceAccount:   ServiceAccount{Namespace: "release-a", Name: "probe"},
		BackendServiceAccount: ServiceAccount{Namespace: "backend", Name: "backend"},
	}
}

func fixtureAuthority() (*storage.NFSReachabilityProbe, *corev1.Node) {
	probe := &storage.NFSReachabilityProbe{
		ObjectMeta: meta.ObjectMeta{Name: "probe-a", UID: types.UID("probe-uid-a"), Generation: 2, ResourceVersion: "9"},
		Spec: storage.NFSReachabilityProbeSpec{
			ContractVersion: 1, ClusterPublicID: "cluster-a", EndpointFingerprint: "fingerprint-a",
			PolicyRef:               storage.NFSPolicyReference{PublicID: "policy-a", Revision: 3},
			PersistentVolumeTypeRef: storage.NFSVolumeTypeReference{Name: "nfs-a"},
			IntervalSeconds:         60, TimeoutSeconds: 10, MaxOutstandingIntervals: 10,
			Targets: []storage.NFSProbeTarget{{NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a", IdentityLabelValue: "node-public-a"}},
		},
	}
	node := &corev1.Node{ObjectMeta: meta.ObjectMeta{Name: "node-a", UID: "node-uid-a", Labels: map[string]string{identityLabel: "node-public-a"}}}
	return probe, node
}

func fixtureBody() map[string]any {
	return map[string]any{
		"apiVersion": "storage.gpustack.ai/v1alpha1", "kind": observationKind,
		"metadata": map[string]any{
			"name": "nfsobs-kp4z5qof2u7jze4nygs25dhhccfljez263bw6ygnb7ni4qmvvu5a", "namespace": "release-a",
			"uid": "server-assigned-uid", "creationTimestamp": "2026-09-06T12:00:00Z",
		},
		"spec": map[string]any{
			"contractVersion": 1, "clusterPublicID": "cluster-a", "endpointFingerprint": "fingerprint-a",
			"probeRef":          map[string]any{"name": "probe-a", "uid": "probe-uid-a", "generation": 2},
			"policyRef":         map[string]any{"publicID": "policy-a", "revision": 3},
			"node":              map[string]any{"publicID": "node-public-a", "name": "node-a", "uid": "node-uid-a"},
			"intervalStartedAt": "2026-09-06T12:00:00Z", "observedAt": "2026-09-06T12:00:10Z", "outcome": "success",
		},
	}
}

func requestFor(t *testing.T, body map[string]any) admission.Request {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UID: "request-a", Name: fixtureBody()["metadata"].(map[string]any)["name"].(string), Namespace: "release-a",
		Kind:      meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: observationKind},
		Resource:  meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: observationResource},
		Operation: admissionv1.Create, UserInfo: authenticationv1.UserInfo{
			Username: fixtureConfig().ProbeServiceAccount.username(),
			Extra: map[string]authenticationv1.ExtraValue{
				serviceaccount.PodNameKey: {"probe-pod"}, serviceaccount.PodUIDKey: {"pod-uid-a"},
				serviceaccount.NodeNameKey: {"node-a"}, serviceaccount.NodeUIDKey: {"node-uid-a"},
			},
		},
		Object: runtime.RawExtension{Raw: raw},
	}}
}

func fixtureHandler(t *testing.T) (*Handler, *fake.Clientset) {
	t.Helper()
	probe, node := fixtureAuthority()
	return fixtureHandlerWithAuthority(t, probe, node)
}

func fixtureHandlerWithAuthority(t *testing.T, probe *storage.NFSReachabilityProbe, node *corev1.Node) (*Handler, *fake.Clientset) {
	t.Helper()
	key := probefence.Key{
		ProbeName: "probe-a", ProbeUID: "probe-uid-a", ProbeGeneration: 2,
		PolicyPublicID: "policy-a", PolicyRevision: 3, ClusterPublicID: "cluster-a",
		PersistentVolumeTypeRef: "nfs-a", EndpointFingerprint: "fingerprint-a",
		NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a",
		IntervalStartedAt: "2026-09-06T12:00:00Z",
	}
	owner := probefence.Owner{
		Namespace: "release-a", PodName: "probe-pod", PodUID: "pod-uid-a", NodeName: "node-a", NodeUID: "node-uid-a",
		ServiceAccountName: "probe",
	}
	lease, err := probefence.NewLease(key, owner, meta.NewMicroTime(time.Date(2026, 9, 6, 12, 0, 1, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
	pod := &corev1.Pod{
		ObjectMeta: meta.ObjectMeta{Name: owner.PodName, Namespace: owner.Namespace, UID: types.UID(owner.PodUID)},
		Spec:       corev1.PodSpec{NodeName: owner.NodeName, ServiceAccountName: owner.ServiceAccountName},
	}
	clients := fake.NewClientset(probe, node, lease, pod)
	h, err := NewHandler(fixtureConfig(), clients)
	if err != nil {
		t.Fatal(err)
	}
	return h, clients
}

func TestAdmissionOperationIdentityAndNamespace(t *testing.T) {
	cases := []struct {
		name    string
		change  func(*admission.Request)
		allowed bool
	}{
		{"probe CREATE", func(_ *admission.Request) {}, true},
		{"Backend CREATE", func(r *admission.Request) { r.UserInfo.Username = fixtureConfig().BackendServiceAccount.username() }, false},
		{"similar probe SA", func(r *admission.Request) { r.UserInfo.Username += "-other" }, false},
		{"unrelated SA", func(r *admission.Request) { r.UserInfo.Username = "system:serviceaccount:other:probe" }, false},
		{"admin CREATE", func(r *admission.Request) {
			r.UserInfo.Username = "admin"
			r.UserInfo.Groups = []string{"system:masters"}
		}, false},
		{"anonymous", func(r *admission.Request) { r.UserInfo = authenticationv1.UserInfo{} }, false},
		{"missing node-bound token", func(r *admission.Request) { r.UserInfo.Extra = nil }, false},
		{"missing Pod-bound token", func(r *admission.Request) {
			delete(r.UserInfo.Extra, serviceaccount.PodUIDKey)
		}, false},
		{"foreign node-bound name", func(r *admission.Request) { r.UserInfo.Extra[serviceaccount.NodeNameKey] = []string{"other"} }, false},
		{"foreign node-bound UID", func(r *admission.Request) { r.UserInfo.Extra[serviceaccount.NodeUIDKey] = []string{"other"} }, false},
		{"ambiguous node-bound token", func(r *admission.Request) {
			r.UserInfo.Extra[serviceaccount.NodeNameKey] = []string{"node-a", "other"}
		}, false},
		{"Backend DELETE malformed old body", func(r *admission.Request) {
			r.Operation = admissionv1.Delete
			r.UserInfo.Username = fixtureConfig().BackendServiceAccount.username()
			r.Object.Raw = nil
			r.OldObject.Raw = []byte(`{"broken":true}`)
		}, true},
		{"probe DELETE", func(r *admission.Request) { r.Operation = admissionv1.Delete }, false},
		{"UPDATE incl PATCH/apply", func(r *admission.Request) { r.Operation = admissionv1.Update }, false},
		{"Backend UPDATE", func(r *admission.Request) {
			r.Operation = admissionv1.Update
			r.UserInfo.Username = fixtureConfig().BackendServiceAccount.username()
		}, false},
		{"CONNECT", func(r *admission.Request) { r.Operation = admissionv1.Connect }, false},
		{"status", func(r *admission.Request) { r.SubResource = "status" }, false},
		{"Backend DELETE status", func(r *admission.Request) {
			r.Operation = admissionv1.Delete
			r.UserInfo.Username = fixtureConfig().BackendServiceAccount.username()
			r.SubResource = "status"
		}, false},
		{"request subresource", func(r *admission.Request) { r.RequestSubResource = "status" }, false},
		{"wrong namespace", func(r *admission.Request) { r.Namespace = otherIdentity }, false},
		{"wrong resource", func(r *admission.Request) { r.Resource.Resource = "nfsreachabilityprobes" }, false},
		{"wrong version", func(r *admission.Request) { r.Kind.Version = "v1" }, false},
		{"converted request kind", func(r *admission.Request) { original := r.Kind; original.Version = "v2"; r.RequestKind = &original }, false},
		{"converted request resource", func(r *admission.Request) {
			original := r.Resource
			original.Version = "v2"
			r.RequestResource = &original
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, clients := fixtureHandler(t)
			req := requestFor(t, fixtureBody())
			tc.change(&req)
			got := h.Handle(context.Background(), req)
			if got.Allowed != tc.allowed || len(got.Patches) != 0 {
				t.Fatalf("allowed=%v want=%v response=%+v", got.Allowed, tc.allowed, got)
			}
			if !tc.allowed || req.Operation == admissionv1.Delete {
				if len(clients.Actions()) != 0 {
					t.Fatal("rejected request or DELETE performed API reads")
				}
			}
		})
	}
}

func TestAdmissionRejectsStrictSpecAndBody(t *testing.T) {
	baseCases := []struct {
		name   string
		change func(map[string]any)
	}{
		{"extra root", func(b map[string]any) { b["endpoint"] = "secret" }},
		{"status body", func(b map[string]any) { b["status"] = map[string]any{} }},
		{"wrong kind", func(b map[string]any) { b["kind"] = "Node" }},
		{"wrong metadata namespace", func(b map[string]any) { b["metadata"].(map[string]any)["namespace"] = otherIdentity }},
		{"wrong name", func(b map[string]any) { b["metadata"].(map[string]any)["name"] = "invented-name" }},
		{"missing clock", func(b map[string]any) { delete(b["metadata"].(map[string]any), "creationTimestamp") }},
		{"null clock", func(b map[string]any) { b["metadata"].(map[string]any)["creationTimestamp"] = nil }},
		{"spec null", func(b map[string]any) { b["spec"] = nil }},
		{"nonempty finalizers", func(b map[string]any) { b["metadata"].(map[string]any)["finalizers"] = []any{"example.test/stuck"} }},
		{"owner reference", func(b map[string]any) {
			b["metadata"].(map[string]any)["ownerReferences"] = []any{map[string]any{"apiVersion": "v1", "kind": "Pod", "name": "pod-a", "uid": "pod-uid"}}
		}},
		{"terminating object", func(b map[string]any) { b["metadata"].(map[string]any)["deletionTimestamp"] = "2026-09-06T12:00:00Z" }},
		{"deletion grace", func(b map[string]any) { b["metadata"].(map[string]any)["deletionGracePeriodSeconds"] = 0 }},
	}
	cases := slices.Grow(baseCases, 20)
	for _, field := range []string{"contractVersion", "probeRef", "policyRef", "clusterPublicID", "endpointFingerprint", "node", "intervalStartedAt", "observedAt", "outcome"} {
		cases = append(cases, struct {
			name   string
			change func(map[string]any)
		}{"missing " + field, func(b map[string]any) { delete(b["spec"].(map[string]any), field) }})
	}
	for _, path := range []string{"spec", "probeRef", "policyRef", "node"} {
		cases = append(cases, struct {
			name   string
			change func(map[string]any)
		}{"unknown " + path, func(b map[string]any) {
			obj := b["spec"].(map[string]any)
			if path != "spec" {
				obj = obj[path].(map[string]any)
			}
			obj["extra"] = true
		}})
	}
	for _, value := range []any{nil, true, 0, -1, "2", 1.5, json.Number("9223372036854775808")} {
		cases = append(cases, struct {
			name   string
			change func(map[string]any)
		}{"bad generation " + reflect.TypeOf(&value).String() + string(mustJSON(t, value)), func(b map[string]any) { b["spec"].(map[string]any)["probeRef"].(map[string]any)["generation"] = value }})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, clients := fixtureHandler(t)
			body := fixtureBody()
			tc.change(body)
			if h.Handle(context.Background(), requestFor(t, body)).Allowed {
				t.Fatal("accepted malformed evidence")
			}
			if len(clients.Actions()) != 0 {
				t.Fatal("malformed wire reached authority API")
			}
		})
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestAdmissionCurrentProbeAndNodeBinding(t *testing.T) {
	cases := []struct {
		name   string
		change func(*storage.NFSReachabilityProbe, *corev1.Node)
	}{
		{"probe UID", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.UID = "replacement" }},
		{"probe generation", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Generation++ }},
		{"policy revision", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.PolicyRef.Revision++ }},
		{"policy ID", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.PolicyRef.PublicID = otherIdentity }},
		{"cluster", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.ClusterPublicID = otherIdentity }},
		{"fingerprint", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.EndpointFingerprint = otherIdentity }},
		{"deleted probe", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.DeletionTimestamp = ptr.To(meta.Now()) }},
		{"empty targets", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.Targets = nil }},
		{"target name", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.Targets[0].NodeName = otherIdentity }},
		{"target UID", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.Targets[0].NodeUID = otherIdentity }},
		{"target label", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) {
			p.Spec.Targets[0].IdentityLabelValue = otherIdentity
		}},
		{"duplicate target", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) {
			p.Spec.Targets = append(p.Spec.Targets, p.Spec.Targets[0])
		}},
		{"unsorted target", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) {
			extra := p.Spec.Targets[0]
			extra.NodePublicID = "aaa"
			extra.IdentityLabelValue = "aaa"
			p.Spec.Targets = append(p.Spec.Targets, extra)
		}},
		{"unsupported probe", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.ContractVersion = 2 }},
		{"interval config", func(p *storage.NFSReachabilityProbe, _ *corev1.Node) { p.Spec.IntervalSeconds = 61 }},
		{"node UID", func(_ *storage.NFSReachabilityProbe, n *corev1.Node) { n.UID = "replacement" }},
		{"node label", func(_ *storage.NFSReachabilityProbe, n *corev1.Node) { n.Labels[identityLabel] = otherIdentity }},
		{"node no label", func(_ *storage.NFSReachabilityProbe, n *corev1.Node) { n.Labels = nil }},
		{"deleted node", func(_ *storage.NFSReachabilityProbe, n *corev1.Node) { n.DeletionTimestamp = ptr.To(meta.Now()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe, node := fixtureAuthority()
			tc.change(probe, node)
			h, _ := fixtureHandlerWithAuthority(t, probe, node)
			if h.Handle(context.Background(), requestFor(t, fixtureBody())).Allowed {
				t.Fatal("accepted stale authority")
			}
		})
	}
	for _, resource := range []string{"nfsreachabilityprobes", "nodes", "leases", "pods"} {
		t.Run(resource+" API failure", func(t *testing.T) {
			h, clients := fixtureHandler(t)
			clients.PrependReactor("get", resource, func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("private endpoint secret")
			})
			response := h.Handle(context.Background(), requestFor(t, fixtureBody()))
			if response.Allowed || bytes.Contains(mustJSON(t, response), []byte("secret")) {
				t.Fatal("API failure did not safely fail closed")
			}
		})
	}
}

func TestAdmissionRequiresExactCurrentProbeLeaseAndLiveOwnerPod(t *testing.T) {
	for _, scenario := range []string{"missing Lease", "changed holder", "missing owner Pod"} {
		t.Run(scenario, func(t *testing.T) {
			h, clients := fixtureHandler(t)
			key := probefence.Key{
				ProbeName: "probe-a", ProbeUID: "probe-uid-a", ProbeGeneration: 2,
				PolicyPublicID: "policy-a", PolicyRevision: 3, ClusterPublicID: "cluster-a",
				PersistentVolumeTypeRef: "nfs-a", EndpointFingerprint: "fingerprint-a",
				NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a",
				IntervalStartedAt: "2026-09-06T12:00:00Z",
			}
			name, err := probefence.Name(key)
			if err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "missing Lease":
				if err := clients.CoordinationV1().Leases("release-a").Delete(context.Background(), name, meta.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			case "changed holder":
				lease, getErr := clients.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{})
				if getErr != nil {
					t.Fatal(getErr)
				}
				lease.Spec.HolderIdentity = ptr.To("storage-probe/foreign")
				if _, err = clients.CoordinationV1().Leases("release-a").Update(context.Background(), lease, meta.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "missing owner Pod":
				if err := clients.CoreV1().Pods("release-a").Delete(context.Background(), "probe-pod", meta.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if response := h.Handle(context.Background(), requestFor(t, fixtureBody())); response.Allowed {
				t.Fatal("Observation admitted without exact live probe fence")
			}
		})
	}
}

func TestAdmissionDirectReadOptionsAndHTTPReview(t *testing.T) {
	h, clients := fixtureHandler(t)
	request := requestFor(t, fixtureBody())
	review := admissionv1.AdmissionReview{TypeMeta: meta.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"}, Request: &request.AdmissionRequest}
	httpReq := httptest.NewRequest(http.MethodPost, WebhookPath, bytes.NewReader(mustJSON(t, review)))
	httpReq.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	h.HTTPWebhook().ServeHTTP(response, httpReq)
	var got admissionv1.AdmissionReview
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Response == nil || !got.Response.Allowed || got.Response.UID != request.UID {
		t.Fatalf("bad HTTP review: %s", response.Body)
	}
	actions := clients.Actions()
	if len(actions) != 4 {
		t.Fatalf("want exactly four direct reads, got %v", actions)
	}
	for i, resource := range []string{"nfsreachabilityprobes", "nodes", "leases", "pods"} {
		action, ok := actions[i].(clienttesting.GetActionImpl)
		expectedNamespace := ""
		if resource == "leases" || resource == "pods" {
			expectedNamespace = "release-a"
		}
		if !ok || action.GetVerb() != "get" || action.GetResource().Resource != resource || action.GetNamespace() != expectedNamespace || action.GetGetOptions().ResourceVersion != "" {
			t.Fatalf("non-current/non-cluster direct read: %#v", actions[i])
		}
	}
}

func TestDefaultOffAndInertFailClosedConfiguration(t *testing.T) {
	if h, err := NewHandler(Config{}, nil); h != nil || err != nil {
		t.Fatal("default enabled")
	}
	if c, err := Configuration(Config{}, admreg.WebhookClientConfig{}); c != nil || err != nil {
		t.Fatal("default configuration created")
	}
	if h, err := NewHandler(fixtureConfig(), nil); h != nil || err == nil {
		t.Fatal("accepted missing clients")
	}
	config := fixtureConfig()
	config.ProbeServiceAccount.Namespace = otherIdentity
	if _, err := NewHandler(config, fake.NewClientset()); err == nil {
		t.Fatal("accepted probe outside release")
	}
	config = fixtureConfig()
	config.BackendServiceAccount = config.ProbeServiceAccount
	if _, err := NewHandler(config, fake.NewClientset()); err == nil {
		t.Fatal("accepted same probe and Backend identity")
	}
	cc := admreg.WebhookClientConfig{Service: &admreg.ServiceReference{Namespace: "release-a", Name: "operator", Path: ptr.To(WebhookPath)}, CABundle: []byte("test-ca")}
	generated, err := Configuration(fixtureConfig(), cc)
	if err != nil {
		t.Fatal(err)
	}
	w := generated.Webhooks[0]
	if *w.FailurePolicy != admreg.Fail || *w.MatchPolicy != admreg.Exact || w.NamespaceSelector != nil || w.ObjectSelector != nil || *w.SideEffects != admreg.SideEffectClassNone || !reflect.DeepEqual(w.Rules[0].Resources, []string{observationResource, observationResource + "/*"}) {
		t.Fatal("configuration can bypass rejection")
	}
	if _, err := Configuration(fixtureConfig(), admreg.WebhookClientConfig{}); err == nil {
		t.Fatal("accepted incomplete transport config")
	}
}
