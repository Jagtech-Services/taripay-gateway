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
