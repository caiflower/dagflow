package sso

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"

	"github.com/caiflower/common-tools/pkg/logger"
)

func init() {
	Register("header", NewHeaderPlugin)
}

// HeaderPlugin authenticates users via trusted reverse-proxy headers (e.g. OAuth2 Proxy or corporate gateway).
type HeaderPlugin struct {
	userHeader         string
	nameHeader         string
	emailHeader        string
	sharedSecretHeader string
	sharedSecret       string
}

// NewHeaderPlugin constructs a trusted-header SSO plugin.
// shared_secret is required unless allow_insecure_no_secret="true" is explicitly configured.
func NewHeaderPlugin(options map[string]string) (SSOPlugin, error) {
	secret := strings.TrimSpace(options["shared_secret"])
	allowInsecure := strings.EqualFold(strings.TrimSpace(options["allow_insecure_no_secret"]), "true")
	if secret == "" && !allowInsecure {
		return nil, errors.New("header sso plugin requires shared_secret (or set allow_insecure_no_secret=true behind a strictly isolated proxy)")
	}
	if secret == "" && allowInsecure {
		logger.Warn("auth: header sso plugin running WITHOUT shared_secret; ensure backend is only reachable via trusted proxy")
	}
	return &HeaderPlugin{
		userHeader:         strings.ToLower(defaultIfEmpty(options["user_header"], "X-Forwarded-User")),
		nameHeader:         strings.ToLower(defaultIfEmpty(options["name_header"], "X-Forwarded-Preferred-Username")),
		emailHeader:        strings.ToLower(defaultIfEmpty(options["email_header"], "X-Forwarded-Email")),
		sharedSecretHeader: strings.ToLower(strings.TrimSpace(options["shared_secret_header"])),
		sharedSecret:       secret,
	}, nil
}

func (p *HeaderPlugin) Name() string { return "header" }

func (p *HeaderPlugin) AuthURL(_ context.Context, _, _ string) (string, error) {
	return "", errors.New("header sso plugin does not use redirect flow; authenticate via trusted proxy headers")
}

func (p *HeaderPlugin) Exchange(_ context.Context, _, _ string) (*ExternalIdentity, error) {
	return nil, errors.New("header sso plugin does not support code exchange")
}

// AuthenticateHeader validates optional shared secret and extracts external identity from normalized lowercase headers.
func (p *HeaderPlugin) AuthenticateHeader(_ context.Context, headers map[string]string) (*ExternalIdentity, error) {
	if p.sharedSecret != "" {
		secHeader := p.sharedSecretHeader
		if secHeader == "" {
			secHeader = "x-sso-proxy-secret"
		}
		provided := strings.TrimSpace(headers[secHeader])
		if subtle.ConstantTimeCompare([]byte(provided), []byte(p.sharedSecret)) != 1 {
			return nil, errors.New("invalid proxy shared secret")
		}
	}

	subject := strings.TrimSpace(headers[p.userHeader])
	if subject == "" {
		return nil, errors.New("missing trusted user header")
	}
	email := strings.TrimSpace(headers[p.emailHeader])
	displayName := strings.TrimSpace(headers[p.nameHeader])
	if displayName == "" {
		displayName = subject
	}
	return &ExternalIdentity{
		Provider:    p.Name(),
		Subject:     subject,
		Username:    subject,
		DisplayName: displayName,
		Email:       email,
	}, nil
}
