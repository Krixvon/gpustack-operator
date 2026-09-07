package terminalproducer

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

type runnerFixture struct {
	path  string
	calls []string
	err   error
}

func (r *runnerFixture) Run(_ context.Context, target string) error {
	r.calls = append(r.calls, target)
	if r.err == nil {
		_ = os.WriteFile(r.path, nil, 0o600)
	}
	return r.err
}

func TestHostRequiresAndPerformsRealNFSMountUnmount(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	target := "/var/lib/kubelet/pods/pod-uid/volumes/kubernetes.io~csi/pvc-volume/mount"
	line := "36 25 0:32 / " + target + " rw,relatime - nfs4 server:/share rw\n"
	if err := os.WriteFile(mountInfo, []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	runner := &runnerFixture{path: mountInfo}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: runner}
	attempt := testAttempt()
	if err := host.Ensure(context.Background(), attempt); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != 1 || runner.calls[0] != target {
		t.Fatalf("calls=%#v", runner.calls)
	}
	// Completed exact journal permits restart convergence without pretending an
	// unrelated initially absent mount was a successful unmount.
	if err := host.Ensure(context.Background(), attempt); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != 1 {
		t.Fatalf("restart repeated unmount: %#v", runner.calls)
	}
}

func TestHostInitiallyAbsentMountIsNeverSuccess(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	if err := os.WriteFile(mountInfo, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	if err := host.Ensure(context.Background(), testAttempt()); err == nil {
		t.Fatal("absent mount accepted")
	}
}

func TestHostRejectsDifferentLeaseRVAgainstJournal(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	target := "/var/lib/kubelet/pods/pod-uid/volumes/kubernetes.io~csi/pvc-volume/mount"
	if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+target+" rw - nfs server:/share rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	attempt := testAttempt()
	if err := host.Ensure(context.Background(), attempt); err != nil {
		t.Fatal(err)
	}
	attempt.IntentResourceVersion = "other-rv"
	if err := host.Ensure(context.Background(), attempt); err == nil {
		t.Fatal("different attempt reused journal")
	}
}

func TestHostForgetMissingJournalIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	host := &Host{JournalDir: filepath.Join(dir, "missing")}
	if err := host.Forget("intent-uid"); err != nil {
		t.Fatal(err)
	}
}

func testAttempt() Attempt {
	return Attempt{
		IntentUID: "intent-uid", IntentResourceVersion: "intent-rv", PersistentVolumeName: "pvc-volume",
		Binding: storageBindingFixture(),
	}
}

func storageBindingFixture() storage.NFSTerminalBinding {
	return storage.NFSTerminalBinding{
		ContractVersion: 1, PublicationGeneration: 1, LeaseUID: "lease-uid", LeaseResourceVersion: "lease-rv",
		FenceEpoch: 1, HolderIdentity: "backend-publisher/instance", InstancePublicID: "instance", InstanceUID: "instance-uid",
		RelationshipPublicID: "relationship", PVUID: "pv-uid", OwnerPodUIDs: []string{"pod-uid"}, NodePublicID: "node-public", NodeUID: "node-uid",
	}
}
