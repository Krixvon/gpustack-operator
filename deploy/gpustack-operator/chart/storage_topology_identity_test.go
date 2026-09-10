package chart_test

import (
	"strings"
	"testing"
)

func topologyValues() map[string]any {
	values := enabledValues()
	values["storageAPI"].(map[string]any)["topologyIdentity"] = map[string]any{
		"enabled": true, "clusterPublicID": "stc_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"admissionCredentialSecretName": "topology-admission-key", "admissionCredentialSecretKey": "api-key",
		"reconcileCredentialSecretName": "topology-reconcile-key", "reconcileCredentialSecretKey": "api-key",
		"tlsSecretName": "topology-webhook-tls", "interval": "15s",
	}
	return values
}

func TestTopologyIdentityWorkloadsKeepReaderAndWriterCredentialsSeparate(t *testing.T) {
	output, err := render(t, topologyValues())
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{
		"storage-topology-admission", "storage-topology-reconciler",
		"secretName: topology-admission-key", "secretName: topology-reconcile-key",
		"automountServiceAccountToken: false", "failurePolicy: Fail",
		"operations: [\"CREATE\", \"UPDATE\"]", "resources: [\"nodes\"]",
	} {
		if !strings.Contains(output, required) {
			t.Fatalf("topology runtime missing %q", required)
		}
	}
	_, admission, found := strings.Cut(output, "name: test-gpustack-operator-worker-storage-topology-admission")
	if !found {
		t.Fatal("topology admission workload missing")
	}
	admission, _, found = strings.Cut(admission, "kind: Service")
	if !found {
		t.Fatal("topology admission service boundary missing")
	}
	if strings.Contains(admission, "topology-reconcile-key") {
		t.Fatal("admission reader received reconcile credential")
	}
}

func TestTopologyIdentityStaysDarkAndExternalOwnershipSuppressesWorkloads(t *testing.T) {
	values := topologyValues()
	values["storageAPI"].(map[string]any)["topologyIdentity"].(map[string]any)["enabled"] = false
	output, err := render(t, values)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output, "storage-topology-admission") || strings.Contains(output, "storage-topology-reconciler") {
		t.Fatal("default-off topology workload rendered")
	}
	values = topologyValues()
	values["storageAPI"].(map[string]any)["externalInstallOwnership"] = true
	output, err = render(t, values)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output, "storage-topology-admission") || strings.Contains(output, "storage-topology-reconciler") {
		t.Fatal("externally owned topology workload rendered twice")
	}
}

func TestTopologyIdentityRejectsOneCredentialForBothRoles(t *testing.T) {
	for name, collide := range map[string]func(map[string]any, map[string]any){
		"admission and reconcile": func(storage, topology map[string]any) {
			topology["reconcileCredentialSecretName"] = topology["admissionCredentialSecretName"]
		},
		"Backend and admission": func(storage, topology map[string]any) {
			topology["admissionCredentialSecretName"] = storage["backendReader"].(map[string]any)["credentialSecretName"]
		},
		"Backend and reconcile": func(storage, topology map[string]any) {
			topology["reconcileCredentialSecretName"] = storage["backendReader"].(map[string]any)["credentialSecretName"]
		},
	} {
		t.Run(name, func(t *testing.T) {
			values := topologyValues()
			storage := values["storageAPI"].(map[string]any)
			topology := storage["topologyIdentity"].(map[string]any)
			collide(storage, topology)
			if _, err := render(t, values); err == nil {
				t.Fatal("one credential was accepted for two runtime roles")
			}
		})
	}
}

func TestTopologyIdentityRejectsEveryMissingPublicBinding(t *testing.T) {
	for name, clear := range map[string]func(map[string]any, map[string]any){
		"cluster public ID": func(_, topology map[string]any) { topology["clusterPublicID"] = "" },
		"Backend URL": func(storage, _ map[string]any) {
			storage["backendReader"].(map[string]any)["url"] = ""
		},
		"Backend credential name": func(storage, _ map[string]any) {
			storage["backendReader"].(map[string]any)["credentialSecretName"] = ""
		},
		"Backend credential key": func(storage, _ map[string]any) {
			storage["backendReader"].(map[string]any)["credentialSecretKey"] = ""
		},
		"admission credential name": func(_, topology map[string]any) { topology["admissionCredentialSecretName"] = "" },
		"admission credential key":  func(_, topology map[string]any) { topology["admissionCredentialSecretKey"] = "" },
		"reconcile credential name": func(_, topology map[string]any) { topology["reconcileCredentialSecretName"] = "" },
		"reconcile credential key":  func(_, topology map[string]any) { topology["reconcileCredentialSecretKey"] = "" },
		"TLS Secret name":           func(_, topology map[string]any) { topology["tlsSecretName"] = "" },
	} {
		t.Run(name, func(t *testing.T) {
			values := topologyValues()
			storage := values["storageAPI"].(map[string]any)
			topology := storage["topologyIdentity"].(map[string]any)
			clear(storage, topology)
			if _, err := render(t, values); err == nil {
				t.Fatal("incomplete public binding rendered topology runtime")
			}
		})
	}
}
