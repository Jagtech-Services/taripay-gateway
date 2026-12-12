package safeurl

import (
	"strings"
	"testing"
)

// secret is the password in the test URLs; no error may contain it, or any part of
// it long enough to matter.
const secret = "s3cretPW"

func TestParseHTTP_ErrorsNeverRepeatTheURL(t *testing.T) {
	for raw, want := range map[string]string{
		// A password with an unencoded special character ends the host early:
		// net/url's own errors quote what follows (`invalid port ":s3cretPW"`).
		"https://merchant:" + secret + "/x@shop.example/webhook":    "is not a valid URL",
		"https://merchant:" + secret + "?x@shop.example/webhook":    "is not a valid URL",
		"https://merchant:" + secret + "#x@shop.example/webhook":    "is not a valid URL",
		"https://merchant:" + secret + "%zz@shop.example/webhook":   "is not a valid URL",
		"https://merchant:" + secret + "%@shop.example/webhook":     "is not a valid URL",
		"https://shop.example/%zz" + secret:                         "is not a valid URL",
		"http://[" + secret + "/webhook":                            "is not a valid URL",
		"https://shop.example:" + secret + "/webhook":               "is not a valid URL",
		"https://merchant:1234/" + secret + "@shop.example/webhook": "contains an @ after the host",
		"https://shop.example/webhook?k=v@" + secret:                "contains an @ after the host",
		"https://shop.example/webhook#" + secret:                    "contains #",
		"https://shop.example/webhook#":                             "contains #",
		"merchant:" + secret + "@shop.example/webhook":              "must be an absolute URL",
		"ftp://merchant:" + secret + "@shop.example/webhook":        "must be an absolute URL",
		"shop.example/webhook" + secret:                             "must be an absolute URL",
		"https://merchant:" + secret + "@/webhook":                  "must include a host name",
		"https:///" + secret:                                        "must include a host name",
	} {
		u, err := ParseHTTP(raw)
		if err == nil {
			t.Errorf("ParseHTTP(%q) = %v, want an error", raw, u)
			continue
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ParseHTTP(%q) error = %q, want it to contain %q", raw, err, want)
		}
		for _, part := range []string{secret, "s3cret", "merchant", "shop.example", "webhook"} {
			if strings.Contains(err.Error(), part) {
				t.Errorf("ParseHTTP(%q) error = %q repeats %q", raw, err, part)
			}
		}
	}
}

func TestParseHTTP_Accepts(t *testing.T) {
	for _, raw := range []string{
		"https://shop.example/webhook",
		"http://127.0.0.1:8080/?wc-api=taripay",
		"https://merchant:" + secret + "@shop.example/webhook",
		"https://merchant:s3c%2Fr%40et@shop.example/webhook",
		"http://[::1]:5100",
		"http://walletd:5100/",
		"https://shop.example/webhook?token=" + secret,
	} {
		u, err := ParseHTTP(raw)
		if err != nil || u == nil || u.Hostname() == "" {
			t.Errorf("ParseHTTP(%q) = %v, %v; want it accepted", raw, u, err)
		}
	}
}

func TestDescribe(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"http://127.0.0.1:5100", "http://127.0.0.1:5100 (sha256:" + Fingerprint("http://127.0.0.1:5100") + ")"},
		{"https://u:" + secret + "@shop.example/hook", "https://shop.example (sha256:"},
		{"https://shop.example:8443/hook/" + secret + "?token=" + secret, "https://shop.example:8443 (sha256:"},
		{"http://[::1]:8080/" + secret, "http://[::1]:8080 (sha256:"},
		// Never echoed when it cannot be parsed.
		{"https://u:" + secret + "/x@shop.example/hook", "(not a valid URL; sha256:"},
		{"https://shop.example/hook#" + secret, "(not a valid URL; sha256:"},
	} {
		got := Describe(tc.in)
		if !strings.HasPrefix(got, tc.want) || (tc.in != "" && !strings.HasSuffix(got, Fingerprint(tc.in)+")")) {
			t.Errorf("Describe(%q) = %q, want %q... ending in its fingerprint", tc.in, got, tc.want)
		}
		if strings.Contains(got, secret) || strings.Contains(got, "/hook") {
			t.Errorf("Describe(%q) = %q reveals more than the scheme and host", tc.in, got)
		}
	}
	// The fingerprint is the one sha256sum gives for the exact text (printf %s
	// "https://shop.example/webhook" | sha256sum | cut -c1-8), as the docs say.
	if got := Fingerprint("https://shop.example/webhook"); got != "5cca5043" {
		t.Errorf("Fingerprint() = %q, want 5cca5043", got)
	}
}

func TestIsLoopbackHost(t *testing.T) {
	for host, want := range map[string]bool{
		"localhost": true, "LOCALHOST": true, "127.0.0.1": true, "127.1.2.3": true, "::1": true,
		"localhost.example": false, "shop.example": false, "walletd": false, "10.0.0.1": false, "0.0.0.0": false, "": false, "[::1]": false,
	} {
		if got := IsLoopbackHost(host); got != want {
			t.Errorf("IsLoopbackHost(%q) = %v, want %v", host, got, want)
		}
	}
}
