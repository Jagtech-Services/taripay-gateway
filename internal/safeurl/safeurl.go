// Package safeurl checks the URLs in the gateway's configuration (the webhook
// callback URL and the Ootle wallet daemon URL) without ever repeating them. Either
// may carry credentials, in its user information, its path or its query, so no
// error here contains the URL or any part of it.
package safeurl

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"net/url"
	"strings"
)

// encodeHint ends the errors of ParseHTTP that a special character in a user name or
// password causes.
const encodeHint = "if it has a user name or password, percent-encode any special character in them: / as %2F, ? as %3F, # as %23, @ as %40, % as %25"

// ParseHTTP parses raw as an absolute http:// or https:// URL with a host, the form
// both settings need. Its errors are fixed texts that never contain raw or any part
// of it: a parse error from net/url quotes the text it stumbled on, which for a
// password holding an unencoded "/", "?", "#" or "%" is the password.
//
// It also refuses two forms net/url accepts but that, in a setting meant to be
// requested, only come from a user name or password holding an unencoded special
// character, whose tail then lands in the host, the path or the query and from
// there in DNS queries, errors and the log:
//   - a "#" fragment (never sent with a request, so it has no use here);
//   - an "@" in the path or the query.
//
// The errors start with "is not a valid URL", "must be an absolute URL" or "must
// include a host name", so a caller can put the setting's name in front of them;
// docs/DEPLOYMENT.md's troubleshooting table matches on those texts.
func ParseHTTP(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("is not a valid URL (" + encodeHint + ")")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("must be an absolute URL starting with https:// or http://")
	}
	if u.Hostname() == "" {
		return nil, errors.New("must include a host name after the scheme")
	}
	if u.Fragment != "" || u.RawFragment != "" || strings.Contains(raw, "#") {
		return nil, errors.New("is not a valid URL: it contains #, which starts a fragment that is never sent (" + encodeHint + ")")
	}
	if strings.Contains(u.EscapedPath(), "@") || strings.Contains(u.RawQuery, "@") || strings.Contains(u.Opaque, "@") {
		return nil, errors.New("is not a valid URL: it contains an @ after the host (" + encodeHint + ")")
	}
	return u, nil
}

// Fingerprint is the first 8 hex digits of the SHA-256 of raw, exactly as
// configured: enough to tell whether the URL changed, or to check it against a copy
// (printf %s "$URL" | sha256sum | cut -c1-8). It reveals nothing useful of a
// randomly generated credential in the URL, but a short or guessable password could
// be confirmed against it by trying guesses offline, as against any hash: use long
// random credentials.
func Fingerprint(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:4])
}

// Describe names raw for a log line or a database row: its scheme, host and port
// and its Fingerprint, never its user information, path, query or fragment, which
// can all carry credentials. A URL ParseHTTP refuses is described by its fingerprint
// alone.
func Describe(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := ParseHTTP(raw)
	if err != nil {
		return "(not a valid URL; sha256:" + Fingerprint(raw) + ")"
	}
	return u.Scheme + "://" + u.Host + " (sha256:" + Fingerprint(raw) + ")"
}

// IsLoopbackHost reports whether host (a host name or IP address, without a port or
// brackets) names this machine: "localhost" in any case, or a loopback IP address.
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
