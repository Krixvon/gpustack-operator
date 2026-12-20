package system

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"gpustack.ai/gpustack/pkg/systemname"
	"gpustack.ai/gpustack/pkg/utils/varx"
)

// DefaultPlatformNodeLabel is the node label, as "<key>=<value>", that marks the nodes the
// operator's own components may run on.
//
// The key sits under node-restriction.kubernetes.io/, a prefix the NodeRestriction admission
// plugin forbids a kubelet to set on its own Node: only an administrator can put a node among the
// platform nodes, never the node itself.
const DefaultPlatformNodeLabel = "node-restriction.kubernetes.io/krixvon-platform=true"

var (
	// PlatformNodeLabel is the node label, as "<key>=<value>", every component the worker installs
	// is required to schedule on; empty disables the requirement.
	PlatformNodeLabel = varx.NewOnce(DefaultPlatformNodeLabel)

	// DeviceManagerNamespaces are the namespaces the worker looks for device-manager Pods in.
	DeviceManagerNamespaces = varx.NewOnce([]string{systemname.NamespaceName})
)

// ConfigurePlacement configures where the operator's components run and where the worker finds
// the device-managers.
func ConfigurePlacement(platformNodeLabel string, deviceManagerNamespaces []string) {
	PlatformNodeLabel.Configure(platformNodeLabel)
	DeviceManagerNamespaces.Configure(slices.Clone(deviceManagerNamespaces))
}

// ParsePlatformNodeLabel splits a platform node label "<key>=<value>" into its key and value,
// validating both as a Kubernetes label. An empty label is not an error: it reports that the
// requirement is disabled, with an empty key.
func ParsePlatformNodeLabel(label string) (key, value string, err error) {
	if label == "" {
		return "", "", nil
	}

	key, value, found := strings.Cut(label, "=")
	if !found {
		return "", "", fmt.Errorf("%q: want <key>=<value>", label)
	}
	if errs := validation.IsQualifiedName(key); len(errs) != 0 {
		return "", "", fmt.Errorf("%q: invalid label key: %s", label, strings.Join(errs, "; "))
	}
	if value == "" {
		return "", "", fmt.Errorf("%q: the value must not be empty", label)
	}
	if errs := validation.IsValidLabelValue(value); len(errs) != 0 {
		return "", "", fmt.Errorf("%q: invalid label value: %s", label, strings.Join(errs, "; "))
	}

	return key, value, nil
}

// ValidateDeviceManagerNamespaces checks a device-manager namespace list: at least one entry,
// each a valid namespace name, none repeated.
func ValidateDeviceManagerNamespaces(namespaces []string) error {
	if len(namespaces) == 0 {
		return errors.New("at least one namespace is required")
	}
	seen := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if errs := validation.IsDNS1123Label(ns); len(errs) != 0 {
			return fmt.Errorf("%q: invalid namespace name: %s", ns, strings.Join(errs, "; "))
		}
		if _, dup := seen[ns]; dup {
			return fmt.Errorf("%q: listed more than once", ns)
		}
		seen[ns] = struct{}{}
	}

	return nil
}
