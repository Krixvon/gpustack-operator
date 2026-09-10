package terminalprep

import (
	"strings"
	"testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func TestApprovedCrossLanguageDigests(t *testing.T) {
	binding := storage.NFSTerminalBinding{
		ContractVersion: 1, PublicationGeneration: 4, LeaseUID: "lease-uid", LeaseResourceVersion: "lease-rv",
		FenceEpoch: 2, HolderIdentity: "backend-publisher/instance-1", InstancePublicID: "instance-1",
		InstanceUID: "instance-uid", RelationshipPublicID: "relationship-1", PVUID: "pv-uid",
		OwnerPodUIDs: []string{"pod-uid"}, NodePublicID: "node-public", NodeUID: "node-uid",
	}
	anchor, err := Anchor(binding)
	if err != nil || anchor != "69f8b5a4b8ce18b92c089e96bb90d14975a1c2b4e2503f89e1387b8735720dc0" {
		t.Fatalf("anchor=%q err=%v", anchor, err)
	}
	digest, err := BindingDigest(binding)
	if err != nil || digest != "d26ecee5826e3c8171c7331e28a1d7dddd198a9b1545135779f956610441ce9a" {
		t.Fatalf("binding=%q err=%v", digest, err)
	}
}

func TestPreparationRejectsDigestMismatchAndZeroDigest(t *testing.T) {
	binding := storage.NFSTerminalBinding{
		ContractVersion: 1, PublicationGeneration: 4, LeaseUID: "lease-uid", LeaseResourceVersion: "lease-rv",
		FenceEpoch: 2, HolderIdentity: "backend-publisher/instance-1", InstancePublicID: "instance-1",
		InstanceUID: "instance-uid", RelationshipPublicID: "relationship-1", PVUID: "pv-uid",
		OwnerPodUIDs: []string{"pod-uid"}, NodePublicID: "node-public", NodeUID: "node-uid",
	}
	if _, err := NewLease("release", "detach-instance-1-2", "node-public", "intent-uid", "intent-rv", binding, strings.Repeat("0", 64)); err == nil {
		t.Fatal("zero mounts digest accepted")
	}
	mounts, _ := MountsDigest([]string{"/mount"})
	lease, err := NewLease("release", "detach-instance-1-2", "node-public", "intent-uid", "intent-rv", binding, mounts)
	if err != nil {
		t.Fatal(err)
	}
	lease.Annotations[BindingDigestKey] = mounts
	if _, err = Read(lease, &binding, "intent-uid", "intent-rv", false); err == nil {
		t.Fatal("binding digest mismatch accepted")
	}
}
