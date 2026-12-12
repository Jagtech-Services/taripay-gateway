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
