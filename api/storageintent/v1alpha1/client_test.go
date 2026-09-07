package v1alpha1_test

import (
	"context"
	"testing"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

func TestGeneratedStorageClientScopes(t *testing.T) {
	cases := []struct {
		resource  string
		namespace string
	}{
		{"nfsreachabilityprobes", ""},
		{"nfsreachabilityobservations", "gpustack-system"},
		{"nfsplacementsnapshots", "gpustack-system"},
		{"nfsdetachintents", "gpustack-system"},
		{"nfsunmountreceipts", "gpustack-system"},
	}
	for _, tc := range cases {
		t.Run(tc.resource, func(t *testing.T) {
			clientset := fake.NewSimpleClientset()
			client := clientset.StorageIntentV1alpha1()
			metadata := meta.ObjectMeta{Name: "contract-fixture", Namespace: tc.namespace}
			var err error
			switch tc.resource {
			case "nfsreachabilityprobes":
				_, err = client.NFSReachabilityProbes().Create(context.Background(), &storage.NFSReachabilityProbe{ObjectMeta: metadata}, meta.CreateOptions{})
			case "nfsreachabilityobservations":
				_, err = client.NFSReachabilityObservations(tc.namespace).Create(context.Background(), &storage.NFSReachabilityObservation{ObjectMeta: metadata}, meta.CreateOptions{})
			case "nfsplacementsnapshots":
				_, err = client.NFSPlacementSnapshots(tc.namespace).Create(context.Background(), &storage.NFSPlacementSnapshot{ObjectMeta: metadata}, meta.CreateOptions{})
			case "nfsdetachintents":
				_, err = client.NFSDetachIntents(tc.namespace).Create(context.Background(), &storage.NFSDetachIntent{ObjectMeta: metadata}, meta.CreateOptions{})
			case "nfsunmountreceipts":
				_, err = client.NFSUnmountReceipts(tc.namespace).Create(context.Background(), &storage.NFSUnmountReceipt{ObjectMeta: metadata}, meta.CreateOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
			actions := clientset.Actions()
			if len(actions) != 1 {
				t.Fatalf("got %d actions", len(actions))
			}
			action := actions[0]
			if action.GetResource().Group != "storage.gpustack.ai" || action.GetResource().Version != "v1alpha1" || action.GetResource().Resource != tc.resource || action.GetNamespace() != tc.namespace {
				t.Fatalf("wrong mixed-scope action: %#v", action)
			}
		})
	}
}
