package topologyidentity

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	types "k8s.io/apimachinery/pkg/types"
)

type admissionBackendFunc func(context.Context, NodeTuple) (AdmissionDecision, error)

func (f admissionBackendFunc) AdmitNodeName(ctx context.Context, value NodeTuple) (AdmissionDecision, error) {
	return f(ctx, value)
}

func admissionReview(t *testing.T, operation admissionv1.Operation, user string, oldNode, node *corev1.Node) admissionv1.AdmissionResponse {
	t.Helper()
	handler, err := NewAdmissionHandler("cluster-public", "system:serviceaccount:release:topology", admissionBackendFunc(func(_ context.Context, value NodeTuple) (AdmissionDecision, error) {
		return AdmissionDecision{SchemaVersion: 1, NodeTuple: value, Allowed: true, Reason: "name_available", LedgerRevision: 1}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return serveAdmission(t, handler, operation, user, oldNode, node)
}

func serveAdmission(t *testing.T, handler *AdmissionHandler, operation admissionv1.Operation, user string, oldNode, node *corev1.Node) admissionv1.AdmissionResponse {
	t.Helper()
	raw, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	oldRaw, err := json.Marshal(oldNode)
	if err != nil {
		t.Fatal(err)
	}
	review := admissionv1.AdmissionReview{Request: &admissionv1.AdmissionRequest{
		UID: types.UID("review-uid-never-a-node-uid"), Operation: operation,
		Resource: metav1.GroupVersionResource{Version: "v1", Resource: "nodes"},
		UserInfo: authenticationv1.UserInfo{Username: user},
		Object:   runtime.RawExtension{Raw: raw}, OldObject: runtime.RawExtension{Raw: oldRaw},
	}}
	body, err := json.Marshal(review)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, AdmissionWebhookPath, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	result := admissionv1.AdmissionReview{}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil || result.Response == nil {
		t.Fatal("invalid admission response", err)
	}
	return *result.Response
}

func serveAdmissionWithDefault(t *testing.T, operation admissionv1.Operation, user string, oldNode, node *corev1.Node) admissionv1.AdmissionResponse {
	t.Helper()
	handler, err := NewAdmissionHandler("cluster-public", "system:serviceaccount:release:topology", admissionBackendFunc(func(_ context.Context, value NodeTuple) (AdmissionDecision, error) {
		return AdmissionDecision{SchemaVersion: 1, NodeTuple: value, Allowed: true, Reason: "name_matches_permanent_uid", LedgerRevision: 2, NodePublicID: "node-public", ActiveBinding: true}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return serveAdmission(t, handler, operation, user, oldNode, node)
}

func TestNodeCreateUsesObjectUIDAndRejectsProtectedLabel(t *testing.T) {
	base := &corev1.Node{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}, ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: types.UID("server-object-uid")}}
	if result := admissionReview(t, admissionv1.Create, "node-bootstrap", &corev1.Node{}, base); !result.Allowed {
		t.Fatal("server-assigned object UID was confused with AdmissionRequest UID")
	}
	protected := base.DeepCopy()
	protected.Labels = map[string]string{IdentityLabel: "caller-picked"}
	if result := admissionReview(t, admissionv1.Create, "node-bootstrap", &corev1.Node{}, protected); result.Allowed {
		t.Fatal("Node CREATE supplied a protected identity label")
	}
}

func TestProtectedLabelRequiresControllerAndExactActiveBinding(t *testing.T) {
	oldNode := &corev1.Node{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}, ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: types.UID("node-uid")}}
	newNode := oldNode.DeepCopy()
	newNode.Labels = map[string]string{IdentityLabel: "node-public"}
	for _, test := range []struct {
		name, user string
		active     bool
		publicID   string
		allowed    bool
	}{
		{"controller exact active", "system:serviceaccount:release:topology", true, "node-public", true},
		{"other writer", "system:serviceaccount:release:worker", true, "node-public", false},
		{"removed binding", "system:serviceaccount:release:topology", false, "node-public", false},
		{"wrong public identity", "system:serviceaccount:release:topology", true, "other", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler, err := NewAdmissionHandler("cluster-public", "system:serviceaccount:release:topology", admissionBackendFunc(func(_ context.Context, value NodeTuple) (AdmissionDecision, error) {
				return AdmissionDecision{SchemaVersion: 1, NodeTuple: value, Allowed: true, Reason: "name_matches_permanent_uid", LedgerRevision: 2, NodePublicID: test.publicID, ActiveBinding: test.active}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			result := serveAdmission(t, handler, admissionv1.Update, test.user, oldNode, newNode)
			if result.Allowed != test.allowed {
				t.Fatalf("allowed=%v, want %v", result.Allowed, test.allowed)
			}
		})
	}
	labeled := newNode.DeepCopy()
	changed := newNode.DeepCopy()
	changed.Labels[IdentityLabel] = "other"
	if serveAdmissionWithDefault(t, admissionv1.Update, "system:serviceaccount:release:topology", labeled, changed).Allowed {
		t.Fatal("controller changed an existing immutable identity label")
	}
}
