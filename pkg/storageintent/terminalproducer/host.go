package terminalproducer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	"gpustack.ai/gpustack/pkg/storageintent/terminalprep"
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
	Anchor                string   `json:"anchor"`
	IntentUID             string   `json:"intentUID"`
	IntentResourceVersion string   `json:"intentResourceVersion"`
	BindingDigest         string   `json:"bindingDigest"`
	MountsDigest          string   `json:"mountsDigest"`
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

func (h *Host) Prepare(ctx context.Context, attempt Attempt) (Preparation, error) {
	if h == nil || h.Runner == nil || ctx.Err() != nil || !safeSegment(attempt.IntentUID) ||
		!safeSegment(attempt.PersistentVolumeName) || len(attempt.Binding.OwnerPodUIDs) == 0 ||
		!sameOwnerUIDs(attempt.Binding.OwnerPodUIDs) {
		return Preparation{}, errUnavailable
	}
	anchor, err := terminalprep.Anchor(attempt.Binding)
	if err != nil {
		return Preparation{}, errUnavailable
	}
	bindingDigest, err := terminalprep.BindingDigest(attempt.Binding)
	if err != nil {
		return Preparation{}, errUnavailable
	}
	prior, found, err := h.readJournal(anchor)
	if err != nil || (found && (prior.Anchor != anchor || prior.PersistentVolumeName != attempt.PersistentVolumeName ||
		!h.validTargets(attempt, prior.Targets))) {
		return Preparation{}, errUnavailable
	}
	if !found {
		mounts, readErr := readMounts(h.MountInfoPath)
		if readErr != nil {
			return Preparation{}, errUnavailable
		}
		targets := h.targets(attempt, mounts)
		mountsDigest, digestErr := terminalprep.MountsDigest(targets)
		if digestErr != nil {
			return Preparation{}, errUnavailable
		}
		prior = journal{
			Anchor:    anchor,
			IntentUID: attempt.IntentUID, IntentResourceVersion: attempt.IntentResourceVersion,
			BindingDigest: bindingDigest, MountsDigest: mountsDigest,
			PersistentVolumeName: attempt.PersistentVolumeName, Targets: targets,
		}
		if err = h.writeJournal(prior); err != nil {
			return Preparation{}, errUnavailable
		}
	} else {
		mountsDigest, digestErr := terminalprep.MountsDigest(prior.Targets)
		if digestErr != nil || mountsDigest != prior.MountsDigest {
			return Preparation{}, errUnavailable
		}
		next := prior
		next.IntentUID, next.IntentResourceVersion, next.BindingDigest = attempt.IntentUID, attempt.IntentResourceVersion, bindingDigest
		if !reflect.DeepEqual(next, prior) {
			if err = h.writeJournal(next); err != nil {
				return Preparation{}, errUnavailable
			}
			prior = next
		}
	}
	return Preparation{Anchor: anchor, BindingDigest: bindingDigest, MountsDigest: prior.MountsDigest}, nil
}

func (h *Host) Unmount(ctx context.Context, attempt Attempt) error {
	anchor, err := terminalprep.Anchor(attempt.Binding)
	if h == nil || h.Runner == nil || ctx.Err() != nil || err != nil {
		return errUnavailable
	}
	bindingDigest, err := terminalprep.BindingDigest(attempt.Binding)
	if err != nil {
		return errUnavailable
	}
	prior, found, err := h.readJournal(anchor)
	if err != nil || !found || prior.Anchor != anchor || prior.IntentUID != attempt.IntentUID ||
		prior.IntentResourceVersion != attempt.IntentResourceVersion || prior.BindingDigest != bindingDigest ||
		prior.PersistentVolumeName != attempt.PersistentVolumeName || !h.validTargets(attempt, prior.Targets) {
		return errUnavailable
	}
	mountsDigest, err := terminalprep.MountsDigest(prior.Targets)
	if err != nil || mountsDigest != prior.MountsDigest {
		return errUnavailable
	}
	if prior.Complete {
		return h.assertAbsent(prior.Targets)
	}
	for _, target := range prior.Targets {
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
	if err = h.assertAbsent(prior.Targets); err != nil {
		return err
	}
	prior.Complete = true
	if err = h.writeJournal(prior); err != nil {
		return errUnavailable
	}
	return nil
}

func (h *Host) Forget(anchor string) error {
	if h == nil || !safeSegment(anchor) {
		return errUnavailable
	}
	err := os.Remove(h.journalPath(anchor))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errUnavailable
	}
	return syncDir(h.JournalDir)
}

// JournalAnchors returns only fully validated durable journals. The directory
// is an integrity boundary: an ambiguous entry prevents all garbage collection.
func (h *Host) JournalAnchors() ([]string, error) {
	if h == nil || !filepath.IsAbs(h.JournalDir) || filepath.Clean(h.JournalDir) != h.JournalDir || h.JournalDir == "/" {
		return nil, errUnavailable
	}
	entries, err := os.ReadDir(h.JournalDir)
	if errors.Is(err, os.ErrNotExist) {
		return []string{}, nil
	}
	if err != nil {
		return nil, errUnavailable
	}
	anchors := make([]string, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		// A crash before rename may leave a non-durable temporary file. It has
		// never represented an admitted journal and is not a GC candidate.
		if strings.HasPrefix(entry.Name(), ".terminal-") && strings.HasSuffix(entry.Name(), ".tmp") {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil || !info.Mode().IsRegular() || !strings.HasSuffix(entry.Name(), ".json") {
			return nil, errUnavailable
		}
		raw, readErr := os.ReadFile(filepath.Join(h.JournalDir, entry.Name()))
		var value journal
		if readErr != nil || json.Unmarshal(raw, &value) != nil {
			return nil, errUnavailable
		}
		canonical, marshalErr := json.Marshal(value)
		if marshalErr != nil || !bytes.Equal(raw, canonical) || !h.validJournal(value) ||
			filepath.Base(h.journalPath(value.Anchor)) != entry.Name() || seen[value.Anchor] {
			return nil, errUnavailable
		}
		seen[value.Anchor] = true
		anchors = append(anchors, value.Anchor)
	}
	sort.Strings(anchors)
	return anchors, nil
}

func (h *Host) validJournal(value journal) bool {
	if !validJournalDigest(value.Anchor) || !validJournalDigest(value.BindingDigest) ||
		!validJournalDigest(value.MountsDigest) || !safeSegment(value.IntentUID) ||
		value.IntentResourceVersion == "" || strings.ContainsAny(value.IntentResourceVersion, "\r\n") ||
		!safeSegment(value.PersistentVolumeName) || len(value.Targets) == 0 || !sort.StringsAreSorted(value.Targets) {
		return false
	}
	for i, target := range value.Targets {
		if !filepath.IsAbs(target) || filepath.Clean(target) != target || (i > 0 && value.Targets[i-1] >= target) {
			return false
		}
	}
	digest, err := terminalprep.MountsDigest(value.Targets)
	return err == nil && digest == value.MountsDigest
}

func validJournalDigest(value string) bool {
	if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
		return false
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return false
	}
	for _, value := range raw {
		if value != 0 {
			return true
		}
	}
	return false
}

func (h *Host) validTargets(attempt Attempt, targets []string) bool {
	if len(targets) == 0 || !sort.StringsAreSorted(targets) {
		return false
	}
	allowed := make(map[string]bool, len(attempt.Binding.OwnerPodUIDs))
	for _, uid := range attempt.Binding.OwnerPodUIDs {
		allowed[filepath.Join(h.KubeletRoot, "pods", uid, "volumes/kubernetes.io~csi", attempt.PersistentVolumeName, "mount")] = true
	}
	previous := ""
	for _, target := range targets {
		if !allowed[target] || target <= previous {
			return false
		}
		previous = target
	}
	return true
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

func (h *Host) journalPath(anchor string) string {
	sum := sha256.Sum256([]byte(anchor))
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
	if err = os.Rename(name, h.journalPath(value.Anchor)); err != nil {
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
