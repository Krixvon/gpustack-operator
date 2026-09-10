package nodeprobe

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"
)

type mutableInspector struct {
	mounted bool
	err     error
}

func (i *mutableInspector) Mounted(string) (bool, error) { return i.mounted, i.err }

type processCall struct {
	name string
	args []string
}

type processFixture struct {
	inspector *mutableInspector
	calls     []processCall
	fail      string
	leave     bool
	lazyOnly  bool
}

func (f *processFixture) Run(_ context.Context, name string, args ...string) error {
	f.calls = append(f.calls, processCall{name: name, args: append([]string(nil), args...)})
	switch name {
	case "/usr/bin/mount":
		if f.fail == "mount-timeout" {
			f.inspector.mounted = true
			return context.DeadlineExceeded
		}
		if f.fail == "mount" {
			return &exec.ExitError{}
		}
		f.inspector.mounted = true
	case "/usr/bin/find":
		if f.fail == "read" {
			return &exec.ExitError{}
		}
	case "/usr/bin/umount":
		isLazy := len(args) > 0 && args[0] == "--lazy"
		if !f.leave && (!f.lazyOnly || isLazy) {
			f.inspector.mounted = false
		}
	}
	return nil
}

func TestMountExecutorUsesBoundedLazyDetachWhenNormalUnmountDoesNotDetach(t *testing.T) {
	fixture := &processFixture{inspector: new(mutableInspector), lazyOnly: true}
	executor := testMountExecutor(t, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports"})
	if err != nil || outcome != Success || fixture.inspector.mounted || len(fixture.calls) != 4 {
		t.Fatalf("outcome=%q err=%v calls=%#v mounted=%v", outcome, err, fixture.calls, fixture.inspector.mounted)
	}
	last := fixture.calls[3]
	if last.name != "/usr/bin/umount" || len(last.args) != 4 || last.args[0] != "--lazy" {
		t.Fatalf("lazy cleanup call=%#v", last)
	}
}

func testMountExecutor(t *testing.T, fixture *processFixture) *MountExecutor {
	t.Helper()
	return &MountExecutor{Root: t.TempDir(), Runner: fixture, Inspector: fixture.inspector}
}

func TestMountExecutorPerformsReadOnlyMountReadAndCleanup(t *testing.T) {
	fixture := &processFixture{inspector: new(mutableInspector)}
	executor := testMountExecutor(t, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports", MountOptions: []string{"rw", "hard", "vers=4.1"}})
	if err != nil || outcome != Success {
		t.Fatalf("outcome=%q err=%v", outcome, err)
	}
	if fixture.inspector.mounted || len(fixture.calls) != 3 || fixture.calls[0].name != "/usr/bin/mount" ||
		fixture.calls[1].name != "/usr/bin/find" || fixture.calls[2].name != "/usr/bin/umount" {
		t.Fatalf("calls=%#v mounted=%v", fixture.calls, fixture.inspector.mounted)
	}
	options := fixture.calls[0].args[3]
	for _, required := range []string{"vers=4.1", "ro", "nosuid", "nodev", "noexec", "soft", "timeo=10", "retrans=1", "nolock"} {
		if !strings.Contains(","+options+",", ","+required+",") {
			t.Errorf("options %q missing %q", options, required)
		}
	}
	if strings.Contains(","+options+",", ",rw,") || strings.Contains(","+options+",", ",hard,") {
		t.Fatalf("unsafe PVT options survived: %s", options)
	}
}

func TestMountExecutorFailureTimeoutAndCleanupAreFailClosed(t *testing.T) {
	for _, mode := range []string{"mount", "mount-timeout", "read", "cleanup"} {
		t.Run(mode, func(t *testing.T) {
			fixture := &processFixture{inspector: new(mutableInspector), fail: mode, leave: mode == "cleanup"}
			executor := testMountExecutor(t, fixture)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports"})
			switch mode {
			case "mount":
				if err != nil || outcome != Failure || len(fixture.calls) != 1 {
					t.Fatalf("outcome=%q err=%v calls=%#v", outcome, err, fixture.calls)
				}
			case "mount-timeout":
				if !errors.Is(err, context.DeadlineExceeded) || outcome != Timeout || fixture.inspector.mounted {
					t.Fatalf("outcome=%q err=%v mounted=%v", outcome, err, fixture.inspector.mounted)
				}
			case "read":
				if err != nil || outcome != Failure || fixture.inspector.mounted {
					t.Fatalf("outcome=%q err=%v mounted=%v", outcome, err, fixture.inspector.mounted)
				}
			case "cleanup":
				if !errors.Is(err, ErrMountNamespaceTainted) || outcome != "" || !fixture.inspector.mounted {
					t.Fatalf("outcome=%q err=%v mounted=%v", outcome, err, fixture.inspector.mounted)
				}
			}
		})
	}
}

func TestMountInfoFailureStillCleansThenForcesNamespaceExit(t *testing.T) {
	inspector := &mutableInspector{mounted: true, err: errors.New("mountinfo unavailable")}
	fixture := &processFixture{inspector: inspector}
	executor := testMountExecutor(t, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports"})
	if outcome != "" || !errors.Is(err, ErrMountNamespaceTainted) {
		t.Fatalf("outcome=%q err=%v", outcome, err)
	}
	if len(fixture.calls) != 3 || fixture.calls[1].name != "/usr/bin/umount" || fixture.calls[2].name != "/usr/bin/umount" || fixture.calls[2].args[0] != "--lazy" {
		t.Fatalf("mountinfo failure skipped normal+lazy cleanup: %#v", fixture.calls)
	}
}

func TestMountExecutorMountsAndReadsExactConcreteSubdirectory(t *testing.T) {
	fixture := &processFixture{inspector: new(mutableInspector)}
	executor := testMountExecutor(t, fixture)
	subdir := "tenant-a/volume-a"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports", SubDirectory: &subdir})
	if err != nil || outcome != Success {
		t.Fatalf("outcome=%q err=%v", outcome, err)
	}
	if len(fixture.calls) < 2 || len(fixture.calls[0].args) != 7 || fixture.calls[0].args[5] != "nfs.example:/exports/tenant-a/volume-a" || fixture.calls[1].name != "/usr/bin/find" {
		t.Fatalf("did not mount/read exact subdirectory: %#v", fixture.calls)
	}
}

func TestMountExecutorReadsExactProvisioningParentForProjectedPVCLeaf(t *testing.T) {
	fixture := &processFixture{inspector: new(mutableInspector)}
	executor := testMountExecutor(t, fixture)
	subdir := "tenant-a/principal-a/${pvc.metadata.name}"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	outcome, err := executor.Check(ctx, Endpoint{Server: "nfs.example", Share: "/exports", SubDirectory: &subdir})
	if err != nil || outcome != Success {
		t.Fatalf("outcome=%q err=%v", outcome, err)
	}
	if len(fixture.calls) < 2 || len(fixture.calls[0].args) != 7 ||
		fixture.calls[0].args[5] != "nfs.example:/exports/tenant-a/principal-a" || fixture.calls[1].name != "/usr/bin/find" {
		t.Fatalf("did not mount/read exact provisioning parent: %#v", fixture.calls)
	}
}

func TestMountExecutorRejectsUnsafeInputBeforeSideEffects(t *testing.T) {
	for _, endpoint := range []Endpoint{
		{Server: "nfs", Share: "relative"},
		{Server: "nfs", Share: "/exports", MountOptions: []string{"vers=4.1,bg"}},
		{Server: "nfs", Share: "/exports", MountOptions: []string{"x=contains space"}},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("/absolute")},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("tenant/../escape")},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("${pvc.metadata.name}")},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("tenant/${pvc.metadata.name}/child")},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("tenant/${pvc.metadata.namespace}")},
		{Server: "nfs", Share: "/exports", SubDirectory: stringPointer("tenant/${pvc.metadata.name}/${pvc.metadata.name}")},
	} {
		fixture := &processFixture{inspector: new(mutableInspector)}
		executor := testMountExecutor(t, fixture)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := executor.Check(ctx, endpoint)
		cancel()
		if !errors.Is(err, errUnavailable) || len(fixture.calls) != 0 {
			t.Fatalf("endpoint=%#v err=%v calls=%#v", endpoint, err, fixture.calls)
		}
	}
}

func stringPointer(value string) *string { return &value }
