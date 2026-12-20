package worker

import (
	"context"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gpustack.ai/gpustack/pkg/system"
	"gpustack.ai/gpustack/pkg/worker/kuberess"
)

// TestOptionsPlacementDefaults pins where the two placement settings come from when no flag is
// given: the environment variable when set, the built-in default otherwise. A deployment whose
// args are pinned can set them only through the environment.
func TestOptionsPlacementDefaults(t *testing.T) {
	testCases := []struct {
		name           string
		env            map[string]string
		wantLabel      string
		wantNamespaces []string
	}{
		{
			name:           "built-in defaults",
			wantLabel:      system.DefaultPlatformNodeLabel,
			wantNamespaces: []string{kuberess.SystemNamespaceName},
		},
		{
			name: "from the environment",
			env: map[string]string{
				"GPUSTACK_PLATFORM_NODE_LABEL":       "example.com/pool=platform",
				"GPUSTACK_DEVICE_MANAGER_NAMESPACES": "gpustack-system, gpustack-external ,",
			},
			wantLabel:      "example.com/pool=platform",
			wantNamespaces: []string{"gpustack-system", "gpustack-external"},
		},
		{
			name: "an empty label variable disables the requirement",
			env: map[string]string{
				"GPUSTACK_PLATFORM_NODE_LABEL":       "",
				"GPUSTACK_DEVICE_MANAGER_NAMESPACES": "",
			},
			wantLabel:      "",
			wantNamespaces: []string{kuberess.SystemNamespaceName},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			o := NewOptions()
			assert.Equal(t, tc.wantLabel, o.PlatformNodeLabel)
			assert.Equal(t, tc.wantNamespaces, o.DeviceManagerNamespaces)
		})
	}
}

// TestOptionsPlacementFlags pins the flags overriding the defaults and their validation.
func TestOptionsPlacementFlags(t *testing.T) {
	testCases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "defaults are valid"},
		{name: "an empty label disables the requirement", args: []string{"--platform-node-label="}},
		{
			name:    "a label without a value is refused",
			args:    []string{"--platform-node-label=example.com/pool"},
			wantErr: "--platform-node-label",
		},
		{
			name: "several namespaces",
			args: []string{"--device-manager-namespaces=gpustack-system,gpustack-external"},
		},
		{
			name:    "an invalid namespace is refused",
			args:    []string{"--device-manager-namespaces=gpustack-system,Bad_Name"},
			wantErr: "--device-manager-namespaces",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := NewOptions()
			fs := pflag.NewFlagSet("worker", pflag.ContinueOnError)
			o.AddFlags(fs)
			require.NoError(t, fs.Parse(tc.args))

			err := o.Validate(context.Background())
			if tc.wantErr == "" {
				// Validate checks more than placement; only a placement error matters here.
				if err != nil {
					assert.NotContains(t, err.Error(), "--platform-node-label")
					assert.NotContains(t, err.Error(), "--device-manager-namespaces")
				}
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
