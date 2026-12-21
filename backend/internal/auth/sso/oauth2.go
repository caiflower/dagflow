package sso

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"golang.org/x/oauth2"
)

func init() {
	Register("oauth2", NewOAuth2Plugin)
}

// OAuth2Plugin implements SSOPlugin for generic OAuth2 providers with configurable userinfo JSON fields.
type OAuth2Plugin struct {
	authURL       string
	tokenURL      string
	userInfoURL   string
	clientID      string
	clientSecret  string
	redirectURL   string
	scopes        []string
	subjectField  string
	usernameField string
	nameField     string
	emailField    string
}

// NewOAuth2Plugin constructs a generic OAuth2 SSO plugin from options.
func NewOAuth2Plugin(options map[string]string) (SSOPlugin, error) {
	authURL := strings.TrimSpace(options["auth_url"])
	tokenURL := strings.TrimSpace(options["token_url"])
	userInfoURL := strings.TrimSpace(options["userinfo_url"])
	clientID := strings.TrimSpace(options["client_id"])
	clientSecret := strings.TrimSpace(options["client_secret"])
	if authURL == "" || tokenURL == "" || userInfoURL == "" || clientID == "" || clientSecret == "" {
		return nil, errors.New("oauth2 plugin requires auth_url, token_url, userinfo_url, client_id, and client_secret")
	}

	var scopes []string
	if raw := strings.TrimSpace(options["scopes"]); raw != "" {
		scopes = strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' })
	}

	return &OAuth2Plugin{
		authURL:       authURL,
		tokenURL:      tokenURL,
		userInfoURL:   userInfoURL,
		clientID:      clientID,
		clientSecret:  clientSecret,
		redirectURL:   strings.TrimSpace(options["redirect_url"]),
		scopes:        scopes,
		subjectField:  defaultIfEmpty(options["subject_field"], "id"),
		usernameField: defaultIfEmpty(options["username_field"], "login"),
		nameField:     defaultIfEmpty(options["name_field"], "name"),
		emailField:    defaultIfEmpty(options["email_field"], "email"),
	}, nil
}

func defaultIfEmpty(val, fallback string) string {
	if s := strings.TrimSpace(val); s != "" {
		return s
	}
	return fallback
}

func (p *OAuth2Plugin) Name() string { return "oauth2" }

func (p *OAuth2Plugin) oauthConfig(redirectURI string) *oauth2.Config {
	// Prefer server-configured redirectURL to prevent caller-controlled open redirects.
	redir := p.redirectURL
	if redir == "" {
		redir = strings.TrimSpace(redirectURI)
	}
	return &oauth2.Config{
		ClientID:     p.clientID,
		ClientSecret: p.clientSecret,
		RedirectURL:  redir,
		Scopes:       p.scopes,
		Endpoint: oauth2.Endpoint{
			AuthURL:  p.authURL,
			TokenURL: p.tokenURL,
		},
	}
}

func (p *OAuth2Plugin) AuthURL(_ context.Context, state, redirectURI string) (string, error) {
	return p.oauthConfig(redirectURI).AuthCodeURL(state), nil
}

func (p *OAuth2Plugin) Exchange(ctx context.Context, code, redirectURI string) (*ExternalIdentity, error) {
	cfg := p.oauthConfig(redirectURI)
	token, err := cfg.Exchange(ctx, code)
	if err != nil {
		return nil, fmt.Errorf("oauth2 exchange code: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.userInfoURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	client := cfg.Client(ctx, token)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("oauth2 fetch userinfo: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("oauth2 read userinfo: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("oauth2 userinfo status %d: %s", resp.StatusCode, string(body))
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("oauth2 decode userinfo: %w", err)
	}

	subject := stringifyField(payload, p.subjectField)
	if subject == "" {
		return nil, fmt.Errorf("oauth2 userinfo missing subject field %q", p.subjectField)
	}
	username := stringifyField(payload, p.usernameField)
	if username == "" {
		username = stringifyField(payload, p.emailField)
	}
	if username == "" {
		username = subject
	}
	displayName := stringifyField(payload, p.nameField)
	if displayName == "" {
		displayName = username
	}
	return &ExternalIdentity{
		Provider:    p.Name(),
		Subject:     subject,
		Username:    username,
		DisplayName: displayName,
		Email:       stringifyField(payload, p.emailField),
	}, nil
}

func stringifyField(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return strings.TrimSpace(val)
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%d", int64(val))
		}
		return fmt.Sprintf("%v", val)
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", val))
	}
}
