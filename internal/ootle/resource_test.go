package ootle

import (
	"errors"
	"strings"
	"testing"
)

// The wallet daemon parses a resource address with an optional "resource_" prefix
// and hex digits in either case (ResourceAddress::from_str and hex.rs in
// tari-ootle), and lists it as "resource_" with lower-case hex.
func TestCanonicalResourceAddress(t *testing.T) {
	key := strings.Repeat("ab", 32)
	canonical := "resource_" + key
	for _, in := range []string{canonical, key, strings.ToUpper(key), "resource_" + strings.ToUpper(key), strings.Repeat("Ab", 32)} {
		got, err := CanonicalResourceAddress(in)
		if err != nil || got != canonical {
			t.Errorf("CanonicalResourceAddress(%q) = %q, %v; want %q", in, got, err, canonical)
		}
	}
	if got, err := CanonicalResourceAddress(NativeTariResourceAddress); err != nil || got != NativeTariResourceAddress {
		t.Errorf("native Tari resource: %q, %v", got, err)
	}
	for _, bad := range []string{
		"",
		"resource_",
		"resource_ff",
		"resource_" + key + "ab",
		"resource_" + strings.Repeat("g0", 32),
		"RESOURCE_" + key,
		"Resource_" + key,
		"component_" + key,
		" " + canonical,
		canonical + "\n",
		"resource_resource_" + key,
	} {
		if got, err := CanonicalResourceAddress(bad); !errors.Is(err, ErrInvalidResourceAddress) {
			t.Errorf("CanonicalResourceAddress(%q) = %q, %v; want ErrInvalidResourceAddress", bad, got, err)
		}
	}
}

func TestSameResource(t *testing.T) {
	key := strings.Repeat("cd", 32)
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"resource_" + key, "resource_" + key, true},
		{"resource_" + key, key, true},
		{"resource_" + key, strings.ToUpper(key), true},
		{"resource_" + strings.ToUpper(key), key, true},
		{"resource_" + key, NativeTariResourceAddress, false},
		{"resource_" + key, "", false},
		{"not a resource", "not a resource", true},
		{"not a resource", "NOT A RESOURCE", false},
	} {
		if got := SameResource(tc.a, tc.b); got != tc.want {
			t.Errorf("SameResource(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

// An output the daemon lists in the canonical form of the configured resource is
// in that resource, however the setting spells it. Compared as text, a setting
// without the prefix or in upper-case hex rejected every payment.
func TestCreditProblem_ResourceSpelling(t *testing.T) {
	key := strings.Repeat("ab", 32)
	o := Output{ID: "o", Value: 1, Auth: SpendAuthKey, Resource: "resource_" + key}
	for _, configured := range []string{"resource_" + key, key, "resource_" + strings.ToUpper(key), strings.ToUpper(key)} {
		if problem := o.CreditProblem(configured); problem != "" {
			t.Errorf("configured %q: CreditProblem = %q, want none", configured, problem)
		}
	}
	if problem := o.CreditProblem(NativeTariResourceAddress); !strings.Contains(problem, "not the resource invoices are paid in") {
		t.Errorf("another resource: CreditProblem = %q", problem)
	}
}
