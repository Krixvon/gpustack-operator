package kuberess

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	yaml "gopkg.in/yaml.v3"
	helmaction "helm.sh/helm/v3/pkg/action"
	helmchart "helm.sh/helm/v3/pkg/chart"
	helmloader "helm.sh/helm/v3/pkg/chart/loader"
	helmchartutil "helm.sh/helm/v3/pkg/chartutil"
	helmrelease "helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/releaseutil"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	sigsyaml "sigs.k8s.io/yaml"
)

const _platformKey = "node-restriction.kubernetes.io/krixvon-platform"

// platformAffinityValues enables every optional workload the chart can render, so the render
// covers each template the requirement has to reach: KueueViz, NFD's topology updater, the NFS
// chart's snapshot controller and the uninstall cleanup Job are all off by default.
func platformAffinityValues(extra map[string]any) map[string]any {
	values := map[string]any{
		"cleanupOnUninstall": true,
		"kueue":              map[string]any{"enableKueueViz": true},
		"node-feature-discovery": map[string]any{
			"topologyUpdater": map[string]any{"enable": true},
		},
		"csi-driver-nfs": map[string]any{
			"externalSnapshotter": map[string]any{"enabled": true},
		},
	}
	for k, v := range extra {
		values[k] = v
	}
	return values
}

// renderedPodSpecs returns the pod spec of every workload the chart renders, hooks included,
// keyed by kind/name.
func renderedPodSpecs(t *testing.T, values map[string]any) map[string]core.PodSpec {
	t.Helper()

	chart, err := helmloader.Load(chartDir)
	require.NoError(t, err, "load the operator chart")
	release := renderRelease(t, chart, values)

	manifests := releaseutil.SplitManifests(release.Manifest)
	for _, hook := range release.Hooks {
		manifests[hook.Path+"/"+hook.Name] = hook.Manifest
	}

	specs := make(map[string]core.PodSpec)
	for _, manifest := range manifests {
		var object struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(manifest), &object))
		switch object.Kind {
		case "Deployment", "DaemonSet", "StatefulSet", "Job":
		default:
			continue
		}

		// Decoded through JSON tags: the k8s types carry no yaml ones.
		var workload struct {
			Spec struct {
				Template struct {
					Spec core.PodSpec `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		require.NoError(t, sigsyaml.Unmarshal([]byte(manifest), &workload), "decode %s %s", object.Kind, object.Metadata.Name)
		specs[object.Kind+"/"+object.Metadata.Name] = workload.Spec.Template.Spec
	}
	require.NotEmpty(t, specs, "the chart renders workloads")

	return specs
}

// platformRequired reports whether every required node selector term of the spec carries the
// platform requirement, and whether there is any such term at all.
func platformRequired(spec core.PodSpec, key string, values []string) bool {
	if spec.Affinity == nil || spec.Affinity.NodeAffinity == nil ||
		spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	terms := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		return false
	}
	for _, term := range terms {
		found := false
		for _, expr := range term.MatchExpressions {
			if expr.Key == key && expr.Operator == core.NodeSelectorOpIn && sets.New(expr.Values...).Equal(sets.New(values...)) {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// TestChartPlatformNodeAffinity pins global.platformNodeAffinity reaching every workload the
// release deploys: the worker, the device-managers, Kueue, every NFD component, both CSI drivers
// and the hook Jobs.
func TestChartPlatformNodeAffinity(t *testing.T) {
	// The workloads the requirement must reach, at the chart's own names.
	wantPinned := []string{
		"Deployment/gpustack-operator-worker",
		"Deployment/kueue-controller-manager",
		"Deployment/kueue-kueueviz-backend",
		"Deployment/kueue-kueueviz-frontend",
		"Deployment/node-feature-discovery-master",
		"Deployment/node-feature-discovery-gc",
		"DaemonSet/node-feature-discovery-worker",
		"DaemonSet/node-feature-discovery-topology-updater",
		"Job/node-feature-discovery-prune",
		"Deployment/csi-nfs-controller",
		"DaemonSet/csi-nfs-node",
		"Deployment/snapshot-controller",
		"Deployment/csi-s3-controller",
		"DaemonSet/csi-s3-node",
		"DaemonSet/gpustack-operator-device-manager-nvidia",
		"Job/gpustack-operator-migrate-pre",
		"Job/gpustack-operator-cleanup",
	}
	t.Run("every workload requires the platform label by default", func(t *testing.T) {
		specs := renderedPodSpecs(t, platformAffinityValues(nil))
		for _, name := range wantPinned {
			require.Contains(t, specs, name, "the render carries %s", name)
		}
		for name, spec := range specs {
			assert.True(t, platformRequired(spec, _platformKey, []string{"true"}),
				"%s must require %s In [true]", name, _platformKey)
		}
	})

	t.Run("the worker keeps its default spread next to the requirement", func(t *testing.T) {
		spec := renderedPodSpecs(t, platformAffinityValues(nil))["Deployment/gpustack-operator-worker"]
		require.NotNil(t, spec.Affinity.PodAntiAffinity)
		terms := spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution
		require.Len(t, terms, 1)
		assert.Equal(t, "kubernetes.io/hostname", terms[0].PodAffinityTerm.TopologyKey)
	})

	t.Run("the hook Jobs tolerate what the worker tolerates", func(t *testing.T) {
		// A hook pinned to the platform nodes but tolerating nothing never starts where the only
		// platform nodes are tainted control-plane nodes, which every other workload tolerates.
		specs := renderedPodSpecs(t, platformAffinityValues(nil))
		want := specs["Deployment/gpustack-operator-worker"].Tolerations
		require.NotEmpty(t, want)
		for _, name := range []string{"Job/gpustack-operator-migrate-pre", "Job/gpustack-operator-cleanup"} {
			assert.Equal(t, want, specs[name].Tolerations, "%s", name)
		}
	})

	t.Run("disabled, no workload carries it", func(t *testing.T) {
		specs := renderedPodSpecs(t, platformAffinityValues(map[string]any{
			"global": map[string]any{"platformNodeAffinity": map[string]any{"enabled": false}},
		}))
		for name, spec := range specs {
			if spec.Affinity == nil || spec.Affinity.NodeAffinity == nil ||
				spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
				continue
			}
			for _, term := range spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				for _, expr := range term.MatchExpressions {
					assert.NotEqual(t, _platformKey, expr.Key, "%s", name)
				}
			}
		}
	})

	t.Run("a custom label is used verbatim", func(t *testing.T) {
		specs := renderedPodSpecs(t, platformAffinityValues(map[string]any{
			"global": map[string]any{"platformNodeAffinity": map[string]any{
				"key": "example.com/pool", "values": []any{"a", "b"},
			}},
		}))
		for _, name := range wantPinned {
			assert.True(t, platformRequired(specs[name], "example.com/pool", []string{"a", "b"}), "%s", name)
		}
	})

	t.Run("a component's own affinity is kept and every term of it is narrowed", func(t *testing.T) {
		own := map[string]any{
			"nodeAffinity": map[string]any{
				"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{"matchExpressions": []any{
							map[string]any{"key": "zone-a", "operator": "Exists"},
						}},
						map[string]any{"matchExpressions": []any{
							map[string]any{"key": "zone-b", "operator": "Exists"},
						}},
					},
				},
			},
			"podAntiAffinity": map[string]any{
				"preferredDuringSchedulingIgnoredDuringExecution": []any{
					map[string]any{"weight": 1, "podAffinityTerm": map[string]any{"topologyKey": "kubernetes.io/hostname"}},
				},
			},
		}
		specs := renderedPodSpecs(t, platformAffinityValues(map[string]any{
			"node-feature-discovery": map[string]any{
				"topologyUpdater": map[string]any{"enable": true},
				"worker":          map[string]any{"affinity": own},
			},
			"deviceManager": map[string]any{"affinity": own},
			"csi-driver-nfs": map[string]any{
				"externalSnapshotter": map[string]any{"enabled": true},
				"controller":          map[string]any{"affinity": own},
			},
		}))

		for _, name := range []string{
			"DaemonSet/node-feature-discovery-worker",
			"DaemonSet/gpustack-operator-device-manager-nvidia",
			"Deployment/csi-nfs-controller",
		} {
			spec := specs[name]
			require.True(t, platformRequired(spec, _platformKey, []string{"true"}), "%s", name)
			terms := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
			require.Len(t, terms, 2, "%s keeps both of its own terms", name)
			assert.Equal(t, "zone-a", terms[0].MatchExpressions[0].Key, "%s", name)
			assert.Equal(t, "zone-b", terms[1].MatchExpressions[0].Key, "%s", name)
			assert.NotNil(t, spec.Affinity.PodAntiAffinity, "%s keeps its pod anti-affinity", name)
		}
	})

	t.Run("an enabled requirement naming no value fails the render", func(t *testing.T) {
		chart, err := helmloader.Load(chartDir)
		require.NoError(t, err)
		_, err = renderReleaseE(t, chart, map[string]any{
			"global": map[string]any{"platformNodeAffinity": map[string]any{"values": []any{}}},
		})
		assert.Error(t, err)
	})
}

// renderReleaseE is renderRelease returning the render error instead of failing the test.
func renderReleaseE(t *testing.T, chart *helmchart.Chart, values map[string]any) (*helmrelease.Release, error) {
	t.Helper()

	install := helmaction.NewInstall(&helmaction.Configuration{})
	install.ClientOnly = true
	install.DryRun = true
	install.ReleaseName = "gpustack-operator"
	install.Namespace = SystemNamespaceName
	install.KubeVersion = &helmchartutil.KubeVersion{Version: "v1.33.0", Major: "1", Minor: "33"}

	return install.RunWithContext(t.Context(), chart, values)
}
