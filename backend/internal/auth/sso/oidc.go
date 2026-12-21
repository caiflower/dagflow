package sso

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

func init() {
	Register("oidc", NewOIDCPlugin)
}

// OIDCPlugin implements SSOPlugin using standard OpenID Connect Discovery + OAuth2.
type OIDCPlugin struct {
	issuerURL    string
	clientID     string
	clientSecret string
	redirectURL  string
	scopes       []string

	mu       sync.Mutex
	provider *oidc.Provider
	verifier *oidc.IDTokenVerifier
}

// NewOIDCPlugin constructs an OIDC SSO plugin from options (issuer_url, client_id, client_secret, redirect_url, scopes).
func NewOIDCPlugin(options map[string]string) (SSOPlugin, error) {
	issuer := strings.TrimSpace(options["issuer_url"])
	clientID := strings.TrimSpace(options["client_id"])
	clientSecret := strings.TrimSpace(options["client_secret"])
	redirectURL := strings.TrimSpace(options["redirect_url"])
	if issuer == "" || clientID == "" || clientSecret == "" {
		return nil, errors.New("oidc plugin requires issuer_url, client_id, and client_secret")
	}

	scopes := []string{oidc.ScopeOpenID, "profile", "email"}
	if raw := strings.TrimSpace(options["scopes"]); raw != "" {
		parsed := strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' })
		if len(parsed) > 0 {
			scopes = parsed
		}
	}

	return &OIDCPlugin{
		issuerURL:    issuer,
		clientID:     clientID,
		clientSecret: clientSecret,
		redirectURL:  redirectURL,
		scopes:       scopes,
	}, nil
}

func (p *OIDCPlugin) Name() string { return "oidc" }

func (p *OIDCPlugin) ensureProvider(ctx context.Context) (*oidc.Provider, *oidc.IDTokenVerifier, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.provider != nil && p.verifier != nil {
		return p.provider, p.verifier, nil
	}
	prov, err := oidc.NewProvider(ctx, p.issuerURL)
	if err != nil {
		return nil, nil, fmt.Errorf("oidc discovery (%s): %w", p.issuerURL, err)
	}
	p.provider = prov
	p.verifier = prov.Verifier(&oidc.Config{ClientID: p.clientID})
	return p.provider, p.verifier, nil
}

func (p *OIDCPlugin) oauthConfig(prov *oidc.Provider, redirectURI string) *oauth2.Config {
	// Prefer server-configured redirectURL to prevent caller-controlled open redirects.
	redir := p.redirectURL
	if redir == "" {
		redir = strings.TrimSpace(redirectURI)
	}
	return &oauth2.Config{
		ClientID:     p.clientID,
		ClientSecret: p.clientSecret,
		Endpoint:     prov.Endpoint(),
		RedirectURL:  redir,
		Scopes:       p.scopes,
	}
}

func (p *OIDCPlugin) AuthURL(ctx context.Context, state, redirectURI string) (string, error) {
	prov, _, err := p.ensureProvider(ctx)
	if err != nil {
		return "", err
	}
	return p.oauthConfig(prov, redirectURI).AuthCodeURL(state), nil
}

func (p *OIDCPlugin) Exchange(ctx context.Context, code, redirectURI string) (*ExternalIdentity, error) {
	prov, verifier, err := p.ensureProvider(ctx)
	if err != nil {
		return nil, err
	}
	token, err := p.oauthConfig(prov, redirectURI).Exchange(ctx, code)
	if err != nil {
		return nil, fmt.Errorf("oidc exchange code: %w", err)
	}

	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok || rawIDToken == "" {
		return nil, errors.New("oidc token response missing id_token")
	}
	idToken, err := verifier.Verify(ctx, rawIDToken)
	if err != nil {
		return nil, fmt.Errorf("oidc verify id_token: %w", err)
	}

	var claims struct {
		Subject           string   `json:"sub"`
		PreferredUsername string   `json:"preferred_username"`
		Name              string   `json:"name"`
		Email             string   `json:"email"`
		Groups            []string `json:"groups"`
	}
	if err := idToken.Claims(&claims); err != nil {
		return nil, fmt.Errorf("oidc parse claims: %w", err)
	}

	username := claims.PreferredUsername
	if username == "" {
		username = claims.Email
	}
	if username == "" {
		username = claims.Subject
	}
	displayName := claims.Name
	if displayName == "" {
		displayName = username
	}
	return &ExternalIdentity{
		Provider:    p.Name(),
		Subject:     claims.Subject,
		Username:    username,
		DisplayName: displayName,
		Email:       claims.Email,
		RawGroups:   claims.Groups,
	}, nil
}
