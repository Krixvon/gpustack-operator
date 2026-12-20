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

func labeledNode(name string, labels map[string]string) *core.Node {
	return &core.Node{ObjectMeta: meta.ObjectMeta{Name: name, Labels: labels}}
}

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
	platformNode := labeledNode("k3s-control", map[string]string{
		"node-restriction.kubernetes.io/krixvon-platform": "true",
	})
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
			wantErr:     "no node satisfies the platform node requirement",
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
