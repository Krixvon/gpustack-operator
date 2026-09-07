package nodeprobe

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const cleanupReserve = 2 * time.Second

const pvcNameTemplate = "${pvc.metadata.name}"

// ErrMountNamespaceTainted means a mount may still exist and the process must
// terminate so the private container mount namespace is destroyed.
var ErrMountNamespaceTainted = errors.New("node probe mount namespace tainted")

var mountOptionPattern = regexp.MustCompile(`^[A-Za-z0-9_.:+-]+(?:=[A-Za-z0-9_./:+-]+)?$`)

type ProcessRunner interface {
	Run(context.Context, string, ...string) error
}

type OSProcessRunner struct{}

func (OSProcessRunner) Run(ctx context.Context, name string, args ...string) error {
	// Executables are fixed absolute paths and arguments never pass through a shell.
	//nolint:gosec
	return exec.CommandContext(ctx, name, args...).Run()
}

type MountInspector interface {
	Mounted(string) (bool, error)
}

type ProcMountInspector struct{ Path string }

func (i ProcMountInspector) Mounted(target string) (bool, error) {
	file, err := os.Open(i.Path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	found := false
	for scanner.Scan() {
		left, _, ok := strings.Cut(scanner.Text(), " - ")
		fields := strings.Fields(left)
		if !ok || len(fields) < 6 {
			return false, errUnavailable
		}
		mountpoint := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(fields[4])
		if mountpoint == target {
			if found {
				return false, errUnavailable
			}
			found = true
		}
	}
	if err = scanner.Err(); err != nil {
		return false, err
	}
	return found, nil
}

// MountExecutor performs a private, read-only NFS mount, a bounded READDIR,
// and a verified unmount. No mount is shared with the host or workload Pods.
type MountExecutor struct {
	Root      string
	Runner    ProcessRunner
	Inspector MountInspector
}

func NewMountExecutor(root string) (*MountExecutor, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" {
		return nil, errUnavailable
	}
	return &MountExecutor{Root: root, Runner: OSProcessRunner{}, Inspector: ProcMountInspector{Path: "/proc/self/mountinfo"}}, nil
}

func (e *MountExecutor) Check(ctx context.Context, endpoint Endpoint) (Outcome, error) {
	deadline, ok := ctx.Deadline()
	if e == nil || e.Runner == nil || e.Inspector == nil || !ok || ctx.Err() != nil || time.Until(deadline) <= cleanupReserve {
		return "", errUnavailable
	}
	source, options, err := mountInput(endpoint)
	if err != nil {
		return "", err
	}
	if err = os.MkdirAll(e.Root, 0o700); err != nil {
		return "", errUnavailable
	}
	target, err := os.MkdirTemp(e.Root, "nfs-")
	if err != nil {
		return "", errUnavailable
	}
	defer os.Remove(target)

	work, cancel := context.WithDeadline(ctx, deadline.Add(-cleanupReserve))
	mountErr := e.Runner.Run(work, "/usr/bin/mount", "--types", "nfs", "--options", options, "--", source, target)
	workErr := work.Err()
	cancel()
	mounted, inspectErr := e.Inspector.Mounted(target)
	if inspectErr != nil {
		if cleanupErr := e.cleanup(ctx, deadline, target); cleanupErr != nil {
			return "", cleanupErr
		}
		return "", errUnavailable
	}
	if mountErr != nil {
		if mounted {
			if cleanupErr := e.cleanup(ctx, deadline, target); cleanupErr != nil {
				return "", cleanupErr
			}
		}
		return processOutcome(workErr, mountErr)
	}
	if !mounted {
		if cleanupErr := e.cleanup(ctx, deadline, target); cleanupErr != nil {
			return "", cleanupErr
		}
		return "", errUnavailable
	}

	work, cancel = context.WithDeadline(ctx, deadline.Add(-cleanupReserve))
	readErr := e.Runner.Run(work, "/usr/bin/find", "--", target, "-mindepth", "1", "-maxdepth", "1", "-print", "-quit")
	workErr = work.Err()
	cancel()
	cleanupErr := e.cleanup(ctx, deadline, target)
	if cleanupErr != nil {
		return "", cleanupErr
	}
	if readErr != nil {
		return processOutcome(workErr, readErr)
	}
	return Success, nil
}

func (e *MountExecutor) cleanup(parent context.Context, deadline time.Time, target string) error {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return ErrMountNamespaceTainted
	}
	if remaining > cleanupReserve {
		remaining = cleanupReserve
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), remaining)
	defer cancel()
	normalBudget := remaining / 2
	if normalBudget > time.Second {
		normalBudget = time.Second
	}
	normal, stopNormal := context.WithTimeout(cleanup, normalBudget)
	_ = e.Runner.Run(normal, "/usr/bin/umount", "--no-canonicalize", "--", target)
	stopNormal()
	mounted, inspectErr := e.Inspector.Mounted(target)
	if inspectErr != nil || mounted {
		// The mount lives only in this container namespace. Lazy detach is the
		// bounded last resort after a normal unmount cannot finish; no evidence
		// is published unless mountinfo then proves the target disappeared. If
		// mountinfo itself is broken, attempting lazy detach is still mandatory.
		_ = e.Runner.Run(cleanup, "/usr/bin/umount", "--lazy", "--no-canonicalize", "--", target)
		mounted, inspectErr = e.Inspector.Mounted(target)
		if inspectErr != nil || mounted {
			return ErrMountNamespaceTainted
		}
	}
	// An interrupted umount can report failure after the kernel detached it.
	return nil
}

func processOutcome(contextErr, err error) (Outcome, error) {
	if errors.Is(contextErr, context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return Timeout, context.DeadlineExceeded
	}
	if errors.Is(contextErr, context.Canceled) || errors.Is(err, context.Canceled) {
		return "", context.Canceled
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return Failure, nil
	}
	return "", errUnavailable
}

func mountInput(endpoint Endpoint) (string, string, error) {
	if !validText(endpoint.Server) || !validText(endpoint.Share) || !filepath.IsAbs(endpoint.Share) || filepath.Clean(endpoint.Share) != endpoint.Share {
		return "", "", errUnavailable
	}
	blocked := map[string]bool{
		"rw": true, "ro": true, "suid": true, "nosuid": true, "dev": true, "nodev": true, "exec": true, "noexec": true,
		"hard": true, "soft": true, "softerr": true, "softreval": true, "timeo": true, "retrans": true,
		"bind": true, "rbind": true, "move": true, "remount": true, "bg": true, "retry": true,
	}
	options := make([]string, 0, len(endpoint.MountOptions)+8)
	for _, option := range endpoint.MountOptions {
		if !mountOptionPattern.MatchString(option) || strings.Contains(option, ",") {
			return "", "", errUnavailable
		}
		key, _, _ := strings.Cut(strings.ToLower(option), "=")
		if blocked[key] {
			continue
		}
		options = append(options, option)
	}
	// The final values cannot be relaxed by PVT options. soft/timeo/retrans bound
	// an otherwise uninterruptible NFS read; nolock avoids a side daemon for v3.
	options = append(options, "ro", "nosuid", "nodev", "noexec", "soft", "timeo=10", "retrans=1", "nolock")
	share := endpoint.Share
	if endpoint.SubDirectory != nil {
		subdir := *endpoint.SubDirectory
		if path.IsAbs(subdir) || path.Clean(subdir) != subdir || subdir == "." {
			return "", "", errUnavailable
		}
		components := strings.Split(subdir, "/")
		for index, component := range components {
			if component == "" || component == "." || component == ".." {
				return "", "", errUnavailable
			}
			if strings.Contains(component, "${") && (component != pvcNameTemplate || index != len(components)-1) {
				return "", "", errUnavailable
			}
		}
		if components[len(components)-1] == pvcNameTemplate {
			// Backend projection appends the future PVC name as the final path
			// component. A cluster-wide pre-PVC probe has no leaf identity, so it
			// mounts and reads the exact non-empty provisioning parent instead of
			// guessing a leaf or treating the template literally. The original
			// raw template remains bound by the endpoint fingerprint and Lease.
			if len(components) == 1 {
				return "", "", errUnavailable
			}
			components = components[:len(components)-1]
		}
		share = path.Join(share, path.Join(components...))
	}
	return endpoint.Server + ":" + share, strings.Join(options, ","), nil
}
