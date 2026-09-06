package observation

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func TestSharedCanonicalNameFixture(t *testing.T) {
	raw, err := os.ReadFile("../../../api/storageintent/v1alpha1/testdata/observation-wire-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			Input []json.RawMessage `json:"input"`
			Name  string            `json:"name"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, tc := range fixture.Cases {
		var uid, node, interval string
		var generation int64
		for i, dest := range []any{&uid, &generation, &node, &interval} {
			if err := json.Unmarshal(tc.Input[i], dest); err != nil {
				t.Fatal(err)
			}
		}
		got, err := CanonicalName(uid, generation, node, interval)
		if err != nil || got != tc.Name || len(got) != 59 {
			t.Fatalf("shared fixture mismatch: %s, %v", got, err)
		}
	}
	if len(fixture.Cases) != 2 {
		t.Fatal("shared fixture changed without contract review")
	}
}

func TestCanonicalStringDoesNotEscapeHTMLOrUnicodeSeparators(t *testing.T) {
	value := "a<&>/\u2028\u2029\"\\z"
	if got, want := canonicalString(value), "\"a<&>/\u2028\u2029\\\"\\\\z\""; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	for _, s := range []string{"", " trailing", "trailing ", "nul\x00", "c1\u0085", string([]byte{0xff})} {
		if _, err := CanonicalName(s, 1, "node", "2026-09-06T12:00:00Z"); err == nil {
			t.Errorf("accepted invalid name input %q", s)
		}
	}
	if _, err := CanonicalName("probe", 0, "node", "2026-09-06T12:00:00Z"); err == nil {
		t.Fatal("accepted zero generation")
	}
}

func TestTimestampCalendarBucketsAndExactFractions(t *testing.T) {
	cases := []struct {
		name, interval, observed, clock string
		allow                           bool
	}{
		{"current", "2026-09-06T12:00:00Z", "2026-09-06T12:00:10Z", "2026-09-06T12:00:00Z", true},
		{"prior9", "2026-09-06T11:51:00Z", "2026-09-06T11:51:59.999999999999999999Z", "2026-09-06T12:00:00Z", true},
		{"prior10", "2026-09-06T11:50:00Z", "2026-09-06T11:50:10Z", "2026-09-06T12:00:00Z", false},
		{"nextbucket", "2026-09-06T12:01:00Z", "2026-09-06T12:01:00Z", "2026-09-06T12:00:59Z", false},
		{"exact30", "2026-09-06T12:00:00Z", "2026-09-06T12:00:30.000000000000000000+00:00", "2026-09-06T12:00:00Z", true},
		{"beyond30subnano", "2026-09-06T12:00:00Z", "2026-09-06T12:00:30.000000000000000001Z", "2026-09-06T12:00:00Z", false},
		{"below30subnano", "2026-09-06T12:00:00Z", "2026-09-06T12:00:29.999999999999999999Z", "2026-09-06T12:00:00Z", true},
		{"earlierthanbucket", "2026-09-06T12:00:00Z", "2026-09-06T11:59:59.999999999999Z", "2026-09-06T12:00:00Z", false},
		{"exactbucketend", "2026-09-06T12:00:00Z", "2026-09-06T12:01:00.000Z", "2026-09-06T12:00:59Z", false},
		{"wrongday", "2026-02-29T12:00:00Z", "2026-02-29T12:00:00Z", "2026-03-01T12:00:00Z", false},
		{"leapday", "2024-02-29T12:00:00Z", "2024-02-29T12:00:00Z", "2024-02-29T12:00:00Z", true},
		{"yearzero", "0000-01-01T12:00:00Z", "0000-01-01T12:00:00Z", "0000-01-01T12:00:00Z", false},
		{"centuriesapart", "1000-01-01T12:00:00Z", "1000-01-01T12:00:00Z", "9999-01-01T12:00:00Z", false},
		{"intervaloffset", "2026-09-06T12:00:00+00:00", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00Z", false},
		{"intervalfraction", "2026-09-06T12:00:00.0Z", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00Z", false},
		{"nonUTC", "2026-09-06T12:00:00Z", "2026-09-06T13:00:00+01:00", "2026-09-06T12:00:00Z", false},
		{"unknownoffset", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00-00:00", "2026-09-06T12:00:00Z", false},
		{"comma", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00,1Z", "2026-09-06T12:00:00Z", false},
		{"leapsecond", "2026-09-06T12:00:00Z", "2026-09-06T12:00:60Z", "2026-09-06T12:00:00Z", false},
		{"missingclock", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00Z", "", false},
		{"fractionalclock", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00Z", "2026-09-06T12:00:00.1Z", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateTimes(storage.NFSReachabilityObservationSpec{IntervalStartedAt: tc.interval, ObservedAt: tc.observed}, tc.clock)
			if (err == nil) != tc.allow {
				t.Fatalf("allow=%v error=%v", tc.allow, err)
			}
		})
	}
}

func TestStrictJSONRejectsAmbiguousInput(t *testing.T) {
	for _, raw := range []string{
		`{"a":1,"a":2}`, `{"a":{"b":1,"b":2}}`, `{"a":"\ud800"}`, `{"a":"\udc00"}`,
		`{"a":"\ud800\u0061"}`, `{"a":"\ud800x"}`, `{"a":"` + string([]byte{0xff}) + `"}`,
		`{"a":1} {}`, `[]`, `null`, `{"a":NaN}`, `{"a":`, `{"a":"\q"}`, `{"a":"\uXYZZ"}`,
		`{"a":` + strings.Repeat("[", 66) + `0` + strings.Repeat("]", 66) + `}`,
	} {
		if _, err := strictJSON([]byte(raw)); err == nil {
			t.Errorf("accepted ambiguous JSON %q", raw)
		}
	}
	for _, raw := range []string{`{"a":"\ud83d\ude00"}`, `{"a":"\\ud800"}`, `{"a":[1,true,null]}`} {
		if _, err := strictJSON([]byte(raw)); err != nil {
			t.Errorf("rejected valid JSON %s", raw)
		}
	}
}
