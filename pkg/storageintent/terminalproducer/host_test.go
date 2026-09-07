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
	prepared, err := host.Prepare(context.Background(), attempt)
	if err != nil || prepared.MountsDigest == "" {
		t.Fatal(err)
	}
	if _, err = os.Stat(host.journalPath(prepared.Anchor)); err != nil {
		t.Fatal("Prepare returned before durable journal publication", err)
	}
	if len(runner.calls) != 0 {
		t.Fatal("Prepare unmounted a live owner")
	}
	if err = host.Unmount(context.Background(), attempt); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != 1 || runner.calls[0] != target {
		t.Fatalf("calls=%#v", runner.calls)
	}
	// Completed exact journal permits restart convergence without pretending an
	// unrelated initially absent mount was a successful unmount.
	if err := host.Unmount(context.Background(), attempt); err != nil {
		t.Fatal(err)
	}
	if len(runner.calls) != 1 {
		t.Fatalf("restart repeated unmount: %#v", runner.calls)
	}
}

func TestHostRejectsCorruptStableJournal(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	target := "/var/lib/kubelet/pods/pod-uid/volumes/kubernetes.io~csi/pvc-volume/mount"
	if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+target+" rw - nfs server:/share rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	prepared, err := host.Prepare(context.Background(), testAttempt())
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(host.journalPath(prepared.Anchor), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = host.Prepare(context.Background(), testAttempt()); err == nil {
		t.Fatal("corrupt journal accepted")
	}
}

func TestHostInitiallyAbsentMountIsNeverSuccess(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	if err := os.WriteFile(mountInfo, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	if _, err := host.Prepare(context.Background(), testAttempt()); err == nil {
		t.Fatal("absent mount accepted")
	}
}

func TestHostRebindsDifferentLeaseRVAgainstStableAnchor(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	target := "/var/lib/kubelet/pods/pod-uid/volumes/kubernetes.io~csi/pvc-volume/mount"
	if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+target+" rw - nfs server:/share rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	attempt := testAttempt()
	first, err := host.Prepare(context.Background(), attempt)
	if err != nil {
		t.Fatal(err)
	}
	attempt.IntentResourceVersion = "other-rv"
	attempt.IntentUID = "replacement-intent"
	attempt.Binding.LeaseResourceVersion = "replacement-lease-rv"
	second, err := host.Prepare(context.Background(), attempt)
	if err != nil || first.Anchor != second.Anchor || first.BindingDigest == second.BindingDigest || first.MountsDigest != second.MountsDigest {
		t.Fatal("identical immutable tuple did not rebind", err)
	}
}

func TestHostForgetMissingJournalIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	host := &Host{JournalDir: filepath.Join(dir, "missing")}
	if err := host.Forget("69f8b5a4b8ce18b92c089e96bb90d14975a1c2b4e2503f89e1387b8735720dc0"); err != nil {
		t.Fatal(err)
	}
}

func TestHostJournalAnchorsListsValidatedDurableJournals(t *testing.T) {
	dir := t.TempDir()
	mountInfo := filepath.Join(dir, "mountinfo")
	target := "/var/lib/kubelet/pods/pod-uid/volumes/kubernetes.io~csi/pvc-volume/mount"
	if err := os.WriteFile(mountInfo, []byte("36 25 0:32 / "+target+" rw - nfs server:/share rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	host := &Host{KubeletRoot: "/var/lib/kubelet", MountInfoPath: mountInfo, JournalDir: filepath.Join(dir, "journal"), Runner: &runnerFixture{path: mountInfo}}
	prepared, err := host.Prepare(context.Background(), testAttempt())
	if err != nil {
		t.Fatal(err)
	}
	anchors, err := host.JournalAnchors()
	if err != nil || len(anchors) != 1 || anchors[0] != prepared.Anchor {
		t.Fatalf("anchors=%#v err=%v", anchors, err)
	}
	if err = os.WriteFile(filepath.Join(host.JournalDir, "ambiguous.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = host.JournalAnchors(); err == nil {
		t.Fatal("ambiguous durable journal inventory accepted")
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
