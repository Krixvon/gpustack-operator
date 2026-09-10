package manager

import (
	"context"
	"net/http"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/systemname"
)

func TestPodUIDLeaderLockUsesReadbackAndExistingIdentity(t *testing.T) {
	p := &core.Pod{ObjectMeta: meta.ObjectMeta{Namespace: systemname.NamespaceName, Name: "operator-0", UID: "real-pod-uid"}, Spec: core.PodSpec{ServiceAccountName: "operator"}}
	c := Config{
		KubeLeaderElection: true, KubeLeaderNamespace: systemname.NamespaceName, KubeLeaderElectionID: "leader.gpustack.ai", KubeLeaderLease: 21 * time.Second, KubeLeaderRenewTimeout: 12 * time.Second,
		LoopbackKubeClient: fake.NewSimpleClientset(p), LoopbackKubeHTTPClient: &http.Client{}, LoopbackKubeRestConfig: rest.Config{Host: "https://unused.invalid"},
		PodUIDLeaderIdentity: &PodUIDLeaderIdentity{systemname.NamespaceName, "operator-0", "real-pod-uid", "operator"},
	}
	lock, err := c.podUIDLeaderLock(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if lock.Identity() != "real-pod-uid" || lock.Describe() != systemname.NamespaceName+"/leader.gpustack.ai" || c.KubeLeaderLease != 21*time.Second {
		t.Fatal("changed configured lease or fabricated identity")
	}
	c.PodUIDLeaderIdentity.PodUID = "stale-pod-uid"
	if _, err := c.podUIDLeaderLock(context.Background()); err == nil {
		t.Fatal("accepted reused Pod name")
	}
	c.PodUIDLeaderIdentity.PodUID = "real-pod-uid"
	c.KubeLeaderElection = false
	if _, err := c.podUIDLeaderLock(context.Background()); err == nil {
		t.Fatal("enabled disabled leader election")
	}
}
