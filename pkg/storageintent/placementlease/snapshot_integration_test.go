package placementlease

import (
	"context"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	auth "k8s.io/api/authentication/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
)

func TestIndependentFenceFeedsActualSnapshotAdmission(t *testing.T) {
	r, o := observerRig(t)
	r.publication.RelationshipPublicID = "relationship"
	r.publication.Pending = &placementadmission.PendingRecord{PriorRevision: 0, CandidateRevision: 1, CandidateDigest: "candidate-digest"}
	backend := publicationFunc(func(context.Context, string) (placementadmission.PublicationReadback, error) {
		return r.publication, nil
	})
	h, err := placementadmission.NewHandler(placementadmission.Config{
		Enabled: true, ReleaseNamespace: "release",
		BackendServiceAccount:  placementadmission.ServiceAccount{Namespace: "backend", Name: "publisher"},
		OperatorServiceAccount: placementadmission.ServiceAccount{Namespace: "release", Name: "operator"},
	}, placementadmission.Dependencies{Clients: r.clients, Backend: backend, Fence: o})
	if err != nil {
		t.Fatal(err)
	}
	s := &storage.NFSPlacementSnapshot{
		TypeMeta:   meta.TypeMeta{APIVersion: storage.GroupName + "/v1alpha1", Kind: "NFSPlacementSnapshot"},
		ObjectMeta: meta.ObjectMeta{Name: r.placement(t).Name, Namespace: "release"}, Spec: storage.NFSPlacementSnapshotSpec{
			ContractVersion: 1, InstancePublicID: "instance", RelationshipPublicID: "relationship", PublicationGeneration: 1, Phase: "Pending",
			PlacementRevision: 0, CandidatePlacementRevision: ptr.To(int64(1)), CandidateDigest: ptr.To("candidate-digest"),
		},
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Name: s.Name, Namespace: s.Namespace, Operation: admissionv1.Create,
		UserInfo: auth.UserInfo{Username: r.handler.config.BackendUsername}, Kind: meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: "NFSPlacementSnapshot"},
		Resource: meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: "nfsplacementsnapshots"},
	}}
	req.Object.Raw = marshal(t, s)
	if h.Handle(context.Background(), req).Allowed {
		t.Fatal("Pending accepted before drain ack")
	}
	r.ack(t)
	if response := h.Handle(context.Background(), req); !response.Allowed {
		t.Fatal("real Snapshot handler rejected independent direct fence", response.Result)
	}
	// The exact same structurally valid Pending carrier and live fence cannot
	// replace a missing durable pending record from the separate Backend reader.
	r.publication.Pending = nil
	if h.Handle(context.Background(), req).Allowed {
		t.Fatal("fence was mistaken for DB publication proof")
	}
}
