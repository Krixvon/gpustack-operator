package podplacement

import (
	"encoding/json"
	"math"
	"os"
	"reflect"
	"testing"
)

func TestSharedPodFenceWire(t *testing.T) {
	b, err := os.ReadFile("testdata/nfs-pod-fence-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Fence       Fence             `json:"fence"`
			Annotations map[string]string `json:"annotations"`
		} `json:"vectors"`
	}
	if err = json.Unmarshal(b, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Vectors) != 2 || fixture.Vectors[1].Fence.PlacementRevision != math.MaxInt64 {
		t.Fatal("fixture shape/int64 loss")
	}
	for _, v := range fixture.Vectors {
		a, err := v.Fence.Annotations()
		if err != nil || !reflect.DeepEqual(a, v.Annotations) {
			t.Fatalf("encode mismatch %v", err)
		}
		f, err := DecodeFence(a)
		if err != nil || f != v.Fence {
			t.Fatalf("decode mismatch %v", err)
		}
		for _, bad := range []string{"0", "-1", "01", "+1", "1.0", "true", "9223372036854775808"} {
			a[GenerationKey] = bad
			if _, err := DecodeFence(a); err == nil {
				t.Fatalf("accepted noncanonical int64 %q", bad)
			}
		}
	}
	for _, bad := range []string{"", " leading", "trailing ", "nul\x00", "line\n", string([]byte{0xff})} {
		f := fixture.Vectors[0].Fence
		f.LeaseResourceVersion = bad
		if _, err = f.Annotations(); err == nil {
			t.Fatalf("accepted opaque %q", bad)
		}
	}
}
