package kuberess

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/system"
)

// defaultPlatformNodeRequirement is the requirement a worker started with no
// --platform-node-label builds.
func defaultPlatformNodeRequirement() platformNodeRequirement {
	r, err := newPlatformNodeRequirement(system.DefaultPlatformNodeLabel)
	if err != nil {
		panic(err)
	}
	return r
}

// labeledNode returns a Ready, schedulable node carrying the given labels.
func labeledNode(name string, labels map[string]string) *core.Node {
	return &core.Node{
		ObjectMeta: meta.ObjectMeta{Name: name, Labels: labels},
		Status: core.NodeStatus{Conditions: []core.NodeCondition{
			{Type: core.NodeReady, Status: core.ConditionTrue},
		}},
	}
}

var _platformLabels = map[string]string{"node-restriction.kubernetes.io/krixvon-platform": "true"}

func Test_newPlatformNodeRequirement(t *testing.T) {
	testCases := []struct {
		name    string
		label   string
		want    platformNodeRequirement
		wantErr bool
	}{
		{
			name:  "the default label",
			label: system.DefaultPlatformNodeLabel,
			want: platformNodeRequirement{
				Enabled: true, Key: "node-restriction.kubernetes.io/krixvon-platform", Values: []string{"true"},
			},
		},
		{name: "an empty label disables the requirement", label: ""},
		{name: "a key without a value is refused", label: "example.com/platform", wantErr: true},
		{name: "an empty value is refused", label: "example.com/platform=", wantErr: true},
		{name: "an invalid key is refused", label: "not a key=true", wantErr: true},
		{name: "an invalid value is refused", label: "example.com/platform=no spaces", wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newPlatformNodeRequirement(tc.label)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func Test_checkPlatformPlacement(t *testing.T) {
	platformNode := labeledNode("k3s-control", _platformLabels)
	notReadyNode := labeledNode("worker-a", _platformLabels)
	notReadyNode.Status.Conditions[0].Status = core.ConditionFalse
	cordonedNode := labeledNode("worker-b", _platformLabels)
	cordonedNode.Spec.Unschedulable = true
	externalNode := labeledNode("gh200-ext", map[string]string{
		"kubernetes.io/arch": "arm64",
	})
	// A node labeled with another value does not satisfy `In ["true"]`.
	otherValueNode := labeledNode("worker-c", map[string]string{
		"node-restriction.kubernetes.io/krixvon-platform": "false",
	})

	testCases := []struct {
		name        string
		nodes       []runtime.Object
		requirement platformNodeRequirement
		migrating   bool
		wantErr     string
	}{
		{
			name:        "installs where a node carries the platform label",
			nodes:       []runtime.Object{platformNode, externalNode},
			requirement: defaultPlatformNodeRequirement(),
		},
		{
			name:        "migrates where a node carries the platform label",
			nodes:       []runtime.Object{platformNode, externalNode},
			requirement: defaultPlatformNodeRequirement(),
			migrating:   true,
		},
		{
			name:        "refuses when no node carries the platform label",
			nodes:       []runtime.Object{externalNode, otherValueNode},
			requirement: defaultPlatformNodeRequirement(),
			wantErr:     "no Ready, schedulable node satisfies the platform node requirement",
		},
		{
			name:        "refuses when every labeled node is NotReady or cordoned",
			nodes:       []runtime.Object{notReadyNode, cordonedNode, externalNode},
			requirement: defaultPlatformNodeRequirement(),
			wantErr:     "no Ready, schedulable node satisfies the platform node requirement",
		},
		{
			name:        "installs where one labeled node is Ready among unusable ones",
			nodes:       []runtime.Object{notReadyNode, cordonedNode, platformNode},
			requirement: defaultPlatformNodeRequirement(),
		},
		{
			name:  "installs anywhere with the requirement disabled",
			nodes: []runtime.Object{externalNode},
		},
		{
			name:      "refuses a migration with the requirement disabled",
			nodes:     []runtime.Object{platformNode},
			migrating: true,
			wantErr:   "refusing to migrate the legacy releases",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cli := kubefake.NewSimpleClientset(tc.nodes...)
			err := checkPlatformPlacement(context.Background(), cli, tc.requirement, tc.migrating)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// Test_gpustackOperatorChartTemplatePlatformNodeAffinity pins the overlay forwarding the
// worker's requirement to the chart: stated when enabled, and stated as disabled rather than left
// out, since the chart enables it by default.
func Test_gpustackOperatorChartTemplatePlatformNodeAffinity(t *testing.T) {
	testCases := []struct {
		name        string
		requirement platformNodeRequirement
		want        map[string]any
	}{
		{
			name:        "enabled",
			requirement: platformNodeRequirement{Enabled: true, Key: "example.com/platform", Values: []string{"yes"}},
			want:        map[string]any{"enabled": true, "key": "example.com/platform", "values": []any{"yes"}},
		},
		{
			name: "disabled",
			want: map[string]any{"enabled": false},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			values := renderOperatorChartValues(t, operatorChartValuesContext(map[string]any{
				"PlatformNodeAffinity": tc.requirement,
			}))
			global, _ := values["global"].(map[string]any)
			assert.Equal(t, tc.want, global["platformNodeAffinity"])
		})
	}
}

// legacyReleaseRecord is the Secret Helm records a release revision in.
func legacyReleaseRecord(release string) *core.Secret {
	return &core.Secret{ObjectMeta: meta.ObjectMeta{
		Namespace: SystemNamespaceName,
		Name:      "sh.helm.release.v1." + release + ".v1",
		Labels:    map[string]string{"owner": "helm", "name": release},
	}}
}

// Test_admitGPUStackOperatorInstall pins the wiring ahead of Helm: the legacy releases found in
// the namespace are what decides both the adoption and whether a disabled requirement refuses.
func Test_admitGPUStackOperatorInstall(t *testing.T) {
	platformNode := labeledNode("k3s-control", _platformLabels)

	testCases := []struct {
		name          string
		objects       []runtime.Object
		requirement   platformNodeRequirement
		wantOwnership bool
		wantErr       string
	}{
		{
			name:        "a fresh install adopts nothing",
			objects:     []runtime.Object{platformNode},
			requirement: defaultPlatformNodeRequirement(),
		},
		{
			name:          "a cluster with a legacy release is migrated with the requirement",
			objects:       []runtime.Object{platformNode, legacyReleaseRecord("gpustack-kueue")},
			requirement:   defaultPlatformNodeRequirement(),
			wantOwnership: true,
		},
		{
			name:    "a cluster with a legacy release is not migrated without the requirement",
			objects: []runtime.Object{platformNode, legacyReleaseRecord("gpustack-node-feature-discovery")},
			wantErr: "refusing to migrate the legacy releases",
		},
		{
			name:        "a cluster with a legacy release is not migrated onto no platform node",
			objects:     []runtime.Object{legacyReleaseRecord("gpustack-csi-driver-nfs")},
			requirement: defaultPlatformNodeRequirement(),
			wantErr:     "no Ready, schedulable node",
		},
		{
			name:    "the requirement disabled, a fresh install proceeds",
			objects: []runtime.Object{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cli := kubefake.NewSimpleClientset(tc.objects...)
			got, err := admitGPUStackOperatorInstall(context.Background(), cli, SystemNamespaceName, tc.requirement)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantOwnership, got)
		})
	}
}

// Test_gpustackOperatorChartTemplateOmitsEmptyGlobal pins the overlay never emitting a bare
// `global:`, which Helm reads as null and which then drops every global default of the chart.
func Test_gpustackOperatorChartTemplateOmitsEmptyGlobal(t *testing.T) {
	data := operatorChartValuesContext(map[string]any{
		"ImageRepository":        "registry.example.com/gpustack-operator",
		"ImageTag":               "v1",
		"ManufacturerIdentities": nil,
	})
	delete(data, "PlatformNodeAffinity")

	values := renderOperatorChartValues(t, data)
	assert.NotContains(t, values, "global")
}
