package main

import (
	"strings"
	"testing"
)

// A callback URL that is not an absolute http(s) URL with a host stops the gateway
// at startup: every webhook sent to it would fail. The error does not repeat the URL,
// which may carry credentials.
func TestCheckWebhookConfig_CallbackURLMustBeAbsoluteHTTP(t *testing.T) {
	for _, callbackURL := range []string{
		"shop.example/webhook",
		"/webhook",
		"ftp://shop.example/webhook",
		"https://",
		"ftp://merchant:s3cret-token@shop.example/webhook",
	} {
		err := checkWebhookConfig(callbackURL, "some-secret")
		if err == nil {
			t.Errorf("checkWebhookConfig(%q) error = nil, want a fatal-startup error", callbackURL)
			continue
		}
		if !strings.Contains(err.Error(), "TARIPAY_WEBHOOK_CALLBACK_URL") {
			t.Errorf("checkWebhookConfig(%q) error = %q, want it to name the setting", callbackURL, err)
		}
		if strings.Contains(err.Error(), "s3cret-token") {
			t.Errorf("checkWebhookConfig() error = %q, must not repeat the URL", err)
		}
	}

	for _, callbackURL := range []string{"https://shop.example/webhook", "http://127.0.0.1:8080/?wc-api=taripay"} {
		if err := checkWebhookConfig(callbackURL, "some-secret"); err != nil {
			t.Errorf("checkWebhookConfig(%q) error = %v, want nil", callbackURL, err)
		}
	}
}

// docs/DEPLOYMENT.md's Step 5 troubleshooting table tells a malformed callback URL
// from a missing HMAC secret by these texts: both errors start with the setting's
// name, so the rows must match on what follows it.
func TestCheckWebhookConfig_ErrorsMatchTheGuidesTroubleshootingRows(t *testing.T) {
	const prefix = "webhook callback URL (TARIPAY_WEBHOOK_CALLBACK_URL)"
	urlTexts := []string{"must be an absolute URL", "must include a host name", "is not a valid URL"}
	const secretText = "is configured but no webhook HMAC secret"

	for callbackURL, want := range map[string]string{
		"shop.example/webhook":     "must be an absolute URL",
		"https://":                 "must include a host name",
		"https://shop.example/%zz": "is not a valid URL",
	} {
		err := checkWebhookConfig(callbackURL, "some-secret")
		if err == nil {
			t.Errorf("checkWebhookConfig(%q) error = nil, want a fatal-startup error", callbackURL)
			continue
		}
		if msg := err.Error(); !strings.HasPrefix(msg, prefix) || !strings.Contains(msg, prefix+" "+want) || strings.Contains(msg, secretText) {
			t.Errorf("checkWebhookConfig(%q) error = %q, want it to start with %q followed by %q, without %q", callbackURL, msg, prefix, want, secretText)
		}
	}

	err := checkWebhookConfig("https://shop.example/webhook", "")
	if err == nil {
		t.Fatal("checkWebhookConfig(callback URL set, secret unset) error = nil, want an error")
	}
	msg := err.Error()
	if !strings.HasPrefix(msg, prefix) || !strings.Contains(msg, secretText) {
		t.Errorf("missing-secret error = %q, want it to start with %q and contain %q", msg, prefix, secretText)
	}
	for _, text := range urlTexts {
		if strings.Contains(msg, text) {
			t.Errorf("missing-secret error = %q contains %q, which the guide's malformed-URL row matches on", msg, text)
		}
	}
}

// The missing-secret error does not repeat the URL either.
func TestCheckWebhookConfig_MissingSecretErrorOmitsTheURL(t *testing.T) {
	err := checkWebhookConfig("https://merchant:s3cret-token@shop.example/webhook", "")
	if err == nil {
		t.Fatal("checkWebhookConfig(callback URL set, secret unset) error = nil, want an error")
	}
	if strings.Contains(err.Error(), "s3cret-token") {
		t.Errorf("checkWebhookConfig() error = %q, must not repeat the URL", err)
	}
}
