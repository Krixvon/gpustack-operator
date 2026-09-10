// Package observation validates create-only storage evidence, not placement authority.
package observation

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

const nameDomain = "storage.gpustack.ai/NFSReachabilityObservation/v1\x00"

var (
	errWire         = errors.New("invalid observation evidence")
	intervalPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:00Z$`)
	observedPattern = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]+))?(?:Z|\+00:00)$`)
)

func validText(s string) bool {
	if s == "" || !utf8.ValidString(s) || strings.TrimFunc(s, unicode.IsSpace) != s {
		return false
	}
	for _, r := range s {
		if r < 32 || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

// canonicalString is JSON for already validated text. Unlike encoding/json it
// does not escape HTML or U+2028/U+2029; this matches the shared Python fixture.
func canonicalString(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

// CanonicalName implements the shared, versioned UTF-8 JSON naming contract.
func CanonicalName(probeUID string, generation int64, nodePublicID, interval string) (string, error) {
	if !validText(probeUID) || !validText(nodePublicID) || generation < 1 {
		return "", errWire
	}
	if _, err := parseInterval(interval); err != nil {
		return "", err
	}
	wire := "[" + canonicalString(probeUID) + "," + strconv.FormatInt(generation, 10) + "," +
		canonicalString(nodePublicID) + "," + canonicalString(interval) + "]"
	digest := sha256.Sum256([]byte(nameDomain + wire))
	return "nfsobs-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:])), nil
}

func parseInterval(s string) (time.Time, error) {
	if !intervalPattern.MatchString(s) {
		return time.Time{}, errWire
	}
	return parseWhole(s)
}

func parseWhole(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil || t.Year() < 1 || t.Format(time.RFC3339) != s {
		return time.Time{}, errWire
	}
	return t, nil
}

// validateTimes never feeds fractional wire timestamps to time.Parse, which
// silently truncates beyond nanoseconds. Whole seconds plus a nonzero fraction
// are enough for exact comparisons against the API-server's integral seconds.
func validateTimes(spec storage.NFSReachabilityObservationSpec, created string) error {
	clock, err := parseWhole(created)
	if err != nil {
		return err
	}
	interval, err := parseInterval(spec.IntervalStartedAt)
	if err != nil {
		return err
	}
	parts := observedPattern.FindStringSubmatch(spec.ObservedAt)
	if parts == nil {
		return errWire
	}
	observed, err := parseWhole(parts[1] + "Z")
	if err != nil {
		return err
	}
	// Unix seconds avoid time.Duration overflow for otherwise valid calendar years.
	start, now, at := interval.Unix(), clock.Unix(), observed.Unix()
	current := now - int64(clock.Second())
	if start > current || current-start > 9*60 || at < start || at-start >= 60 {
		return errWire
	}
	if start-now > 30 || at-now > 30 || (at-now == 30 && strings.Trim(parts[2], "0") != "") {
		return errWire
	}
	return nil
}
