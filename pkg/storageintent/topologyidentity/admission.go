package topologyidentity

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
)

type AdmissionHandler struct {
	clusterPublicID    string
	controllerUsername string
	backend            AdmissionBackend
	decoder            runtime.Decoder
}

func NewAdmissionHandler(clusterPublicID, controllerUsername string, backend AdmissionBackend) (*AdmissionHandler, error) {
	if clusterPublicID == "" || controllerUsername == "" || backend == nil {
		return nil, errors.New("topology admission prerequisites unavailable")
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return &AdmissionHandler{
		clusterPublicID: clusterPublicID, controllerUsername: controllerUsername,
		backend: backend, decoder: serializer.NewCodecFactory(scheme).UniversalDeserializer(),
	}, nil
}

func (h *AdmissionHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	response := &admissionv1.AdmissionResponse{Allowed: false, Result: &metav1.Status{Message: "storage topology admission unavailable"}}
	review := admissionv1.AdmissionReview{}
	defer func() {
		if review.Request != nil {
			response.UID = review.Request.UID
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(admissionv1.AdmissionReview{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "admission.k8s.io/v1",
				Kind:       "AdmissionReview",
			},
			Response: response,
		})
	}()
	if request.Method != http.MethodPost || request.Header.Get("Content-Type") != "application/json" {
		return
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1<<20))
	if decoder.Decode(&review) != nil || decoder.Decode(&struct{}{}) != io.EOF || review.Request == nil {
		return
	}
	req := review.Request
	if req.Resource.Group != "" || req.Resource.Version != "v1" || req.Resource.Resource != "nodes" || req.SubResource != "" {
		return
	}
	object, _, err := h.decoder.Decode(req.Object.Raw, nil, nil)
	if err != nil {
		return
	}
	node, ok := object.(*corev1.Node)
	if !ok || node.Name == "" || node.UID == "" {
		// node.UID is the apiserver-filled object UID. AdmissionRequest.UID is
		// intentionally ignored because it identifies only this review call.
		return
	}
	value := NodeTuple{ClusterPublicID: h.clusterPublicID, NodeName: node.Name, NodeUID: string(node.UID)}
	decision, err := h.backend.AdmitNodeName(request.Context(), value)
	if err != nil || decision.NodeTuple != value {
		return
	}
	newLabel := node.Labels[IdentityLabel]
	switch req.Operation {
	case admissionv1.Create:
		if newLabel != "" || !decision.Allowed || decision.Reason != "name_available" {
			return
		}
	case admissionv1.Update:
		oldObject, _, decodeErr := h.decoder.Decode(req.OldObject.Raw, nil, nil)
		oldNode, oldOK := oldObject.(*corev1.Node)
		if decodeErr != nil || !oldOK || oldNode.Name != node.Name || oldNode.UID != node.UID {
			return
		}
		oldLabel := oldNode.Labels[IdentityLabel]
		if oldLabel == newLabel {
			response.Allowed, response.Result = true, nil
			return
		}
		if oldLabel != "" || newLabel == "" || req.UserInfo.Username != h.controllerUsername ||
			!decision.ActiveBinding || decision.NodePublicID != newLabel {
			return
		}
	default:
		return
	}
	response.Allowed, response.Result = true, nil
}
