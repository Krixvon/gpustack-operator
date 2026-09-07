package terminalproducer

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

// CommandRunner exists so tests exercise the same durable host algorithm.
type CommandRunner interface {
	Run(context.Context, string) error
}

type NSenterUmount struct{}

func (NSenterUmount) Run(ctx context.Context, target string) error {
	// target is assembled only from validated Kubernetes UID/DNS path segments,
	// passed after --, and never interpreted by a shell.
	//nolint:gosec
	return exec.CommandContext(ctx, "/usr/bin/nsenter", "--mount=/proc/1/ns/mnt", "--", "/usr/bin/umount", "--no-canonicalize", "--", target).Run()
}

type journal struct {
	IntentUID             string   `json:"intentUID"`
	IntentResourceVersion string   `json:"intentResourceVersion"`
	BindingDigest         string   `json:"bindingDigest"`
	PersistentVolumeName  string   `json:"persistentVolumeName"`
	Targets               []string `json:"targets"`
	Complete              bool     `json:"complete"`
}

// Host is the production adapter. It enters PID 1's mount namespace and never
// interprets an absent mount as success unless its exact durable journal proves
// this producer had already begun that same attempt.
type Host struct {
	KubeletRoot   string
	MountInfoPath string
	JournalDir    string
	Runner        CommandRunner
}

func NewHost(kubeletRoot, journalDir string) (*Host, error) {
	for _, path := range []string{kubeletRoot, journalDir} {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
			return nil, errUnavailable
		}
	}
	return &Host{KubeletRoot: kubeletRoot, MountInfoPath: "/proc/1/mountinfo", JournalDir: journalDir, Runner: NSenterUmount{}}, nil
}

func (h *Host) Ensure(ctx context.Context, attempt Attempt) error {
	if h == nil || h.Runner == nil || ctx.Err() != nil || !safeSegment(attempt.IntentUID) ||
		!safeSegment(attempt.PersistentVolumeName) || len(attempt.Binding.OwnerPodUIDs) == 0 ||
		!sameOwnerUIDs(attempt.Binding.OwnerPodUIDs) {
		return errUnavailable
	}
	digest, err := bindingDigest(attempt)
	if err != nil {
		return errUnavailable
	}
	prior, found, err := h.readJournal(attempt.IntentUID)
	if err != nil {
		return errUnavailable
	}
	if found && (prior.IntentUID != attempt.IntentUID || prior.IntentResourceVersion != attempt.IntentResourceVersion ||
		prior.BindingDigest != digest || prior.PersistentVolumeName != attempt.PersistentVolumeName) {
		return errUnavailable
	}
	mounts, err := readMounts(h.MountInfoPath)
	if err != nil {
		return errUnavailable
	}
	targets := h.targets(attempt, mounts)
	if !found {
		// A zero-Pod inventory or an already absent kubelet mount is not proof.
		if len(targets) == 0 {
			return errUnavailable
		}
		prior = journal{
			IntentUID: attempt.IntentUID, IntentResourceVersion: attempt.IntentResourceVersion,
			BindingDigest: digest, PersistentVolumeName: attempt.PersistentVolumeName, Targets: targets,
		}
		if err = h.writeJournal(prior); err != nil {
			return errUnavailable
		}
	} else {
		targets = prior.Targets
		if len(targets) == 0 {
			return errUnavailable
		}
	}
	if prior.Complete {
		return h.assertAbsent(targets)
	}
	for _, target := range targets {
		mounted, nfs, err := mountState(h.MountInfoPath, target)
		if err != nil {
			return errUnavailable
		}
		if mounted {
			if !nfs {
				return errUnavailable
			}
			if err = h.Runner.Run(ctx, target); err != nil {
				// The command can be interrupted after the kernel applied unmount.
				mounted, _, checkErr := mountState(h.MountInfoPath, target)
				if checkErr != nil || mounted {
					return errUnavailable
				}
			}
		}
	}
	if err = h.assertAbsent(targets); err != nil {
		return err
	}
	prior.Complete = true
	if err = h.writeJournal(prior); err != nil {
		return errUnavailable
	}
	return nil
}

func (h *Host) Forget(intentUID string) error {
	if h == nil || !safeSegment(intentUID) {
		return errUnavailable
	}
	err := os.Remove(h.journalPath(intentUID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errUnavailable
	}
	return syncDir(h.JournalDir)
}

func (h *Host) targets(attempt Attempt, mounts map[string]string) []string {
	result := make([]string, 0)
	for _, uid := range attempt.Binding.OwnerPodUIDs {
		if !safeSegment(uid) {
			return nil
		}
		target := filepath.Join(h.KubeletRoot, "pods", uid, "volumes/kubernetes.io~csi", attempt.PersistentVolumeName, "mount")
		if fs, ok := mounts[target]; ok && isNFS(fs) {
			result = append(result, target)
		}
	}
	// Only exact owner Pod NodePublish targets are safe. The shared NodeStage
	// globalmount may still serve an unrelated Pod using the retained RWX PV.
	sort.Strings(result)
	return result
}

func (h *Host) assertAbsent(targets []string) error {
	for _, target := range targets {
		mounted, _, err := mountState(h.MountInfoPath, target)
		if err != nil || mounted {
			return errUnavailable
		}
	}
	return nil
}

func (h *Host) journalPath(uid string) string {
	sum := sha256.Sum256([]byte(uid))
	return filepath.Join(h.JournalDir, hex.EncodeToString(sum[:])+".json")
}

func (h *Host) readJournal(uid string) (journal, bool, error) {
	var value journal
	raw, err := os.ReadFile(h.journalPath(uid))
	if errors.Is(err, os.ErrNotExist) {
		return value, false, nil
	}
	if err != nil || json.Unmarshal(raw, &value) != nil || value.Targets == nil {
		return journal{}, false, errUnavailable
	}
	return value, true, nil
}

func (h *Host) writeJournal(value journal) error {
	if err := os.MkdirAll(h.JournalDir, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(h.JournalDir, ".terminal-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err = tmp.Chmod(0o600); err == nil {
		_, err = tmp.Write(raw)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, h.journalPath(value.IntentUID)); err != nil {
		return err
	}
	return syncDir(h.JournalDir)
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func bindingDigest(attempt Attempt) (string, error) {
	raw, err := json.Marshal(struct {
		UID  string         `json:"uid"`
		RV   string         `json:"rv"`
		Spec storageBinding `json:"spec"`
	}{attempt.IntentUID, attempt.IntentResourceVersion, storageBinding(attempt.Binding)})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type storageBinding storage.NFSTerminalBinding

func safeSegment(value string) bool {
	if value == "" || value == "." || value == ".." {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func readMounts(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	result := make(map[string]string)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		left, right, ok := strings.Cut(scanner.Text(), " - ")
		if !ok {
			return nil, fmt.Errorf("invalid mountinfo")
		}
		fields, after := strings.Fields(left), strings.Fields(right)
		if len(fields) < 6 || len(after) < 3 {
			return nil, fmt.Errorf("invalid mountinfo")
		}
		mount, err := unescapeMount(fields[4])
		if err != nil {
			return nil, err
		}
		if _, duplicate := result[mount]; duplicate {
			return nil, fmt.Errorf("duplicate mount")
		}
		result[mount] = after[0]
	}
	return result, scanner.Err()
}

func unescapeMount(value string) (string, error) {
	replacer := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	value = replacer.Replace(value)
	if !filepath.IsAbs(value) || filepath.Clean(value) != value {
		return "", errUnavailable
	}
	return value, nil
}

func mountState(path, target string) (bool, bool, error) {
	mounts, err := readMounts(path)
	if err != nil {
		return false, false, err
	}
	fs, ok := mounts[target]
	return ok, isNFS(fs), nil
}

func isNFS(fs string) bool { return fs == "nfs" || fs == "nfs4" }
