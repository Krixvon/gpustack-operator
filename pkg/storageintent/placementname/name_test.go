package placementname_test

import (
	"encoding/json"
	"os"
	"regexp"
	"testing"

	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

func TestBackendReservedIdentityNamesMatch(t *testing.T) {
	raw, err := os.ReadFile("testdata/nfs-placement-name-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Identity string `json:"instancePublicID"`
			Name     string `json:"carrierName"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Vectors) != 2 {
		t.Fatal("expected both independent Backend vectors")
	}
	for _, v := range fixture.Vectors {
		got, err := placementname.CanonicalName(v.Identity)
		if err != nil || got != v.Name {
			t.Fatalf("name mismatch: %q, %v", got, err)
		}
		if !regexp.MustCompile(`^nfsplace-[a-z2-7]{52}$`).MatchString(got) {
			t.Fatal("invalid carrier name")
		}
	}
}

func TestExactUTF8IdentityBytesArePreserved(t *testing.T) {
	// Fixed outputs read from the Backend implementation at 536763c36;
	// these exercise encoding behavior outside the two shared fixture vectors.
	for _, v := range []struct{ identity, name string }{
		{"a<&>/\u2028\u2029\"\\z", "nfsplace-knsauv4sbgs3gyshltg3aprnssiduwfzwga3jxcakizcb64stixa"},
		{"é", "nfsplace-lkvn64lwdyg5neir3mln4zkdcjpdaq3tea6s5j3rfcgbos7t6wsq"},
		{"e\u0301", "nfsplace-efzdxfvvyk54reul4zncjywqoe2fhlaaikyjmab4poo4x43dvq7q"},
	} {
		got, err := placementname.CanonicalName(v.identity)
		if err != nil || got != v.name {
			t.Fatalf("UTF-8 contract mismatch: %q %v", got, err)
		}
	}
}

func TestInvalidIdentityNeverProducesCarrierName(t *testing.T) {
	for _, id := range []string{"", " leading", "trailing ", "\u00a0edge", "edge\u2003", "a\x00b", "a\x1fb", "a\x7fb", "a\u0085b", "a\u009fb", string([]byte{0xff}), string([]byte{0xed, 0xa0, 0x80})} {
		got, err := placementname.CanonicalName(id)
		if err == nil || got != "" {
			t.Fatalf("invalid identity produced %q", got)
		}
		if err.Error() != "invalid placement instance public identity" {
			t.Fatal("error must not expose the supplied identity")
		}
	}
}
