package sso

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// ExternalIdentity represents a normalized user identity returned by an SSO plugin.
type ExternalIdentity struct {
	Provider    string   `json:"provider"`
	Subject     string   `json:"subject"`
	Username    string   `json:"username"`
	DisplayName string   `json:"displayName"`
	Email       string   `json:"email"`
	RawGroups   []string `json:"rawGroups,omitempty"`
}

// SSOPlugin defines the pluggable extension interface for external SSO providers.
type SSOPlugin interface {
	Name() string
	AuthURL(ctx context.Context, state, redirectURI string) (string, error)
	Exchange(ctx context.Context, code, redirectURI string) (*ExternalIdentity, error)
}

// HeaderAuthenticator is an optional interface for trusted-proxy / corporate gateway SSO plugins.
type HeaderAuthenticator interface {
	AuthenticateHeader(ctx context.Context, headers map[string]string) (*ExternalIdentity, error)
}

// Factory constructs an SSOPlugin from provider-specific configuration options.
type Factory func(options map[string]string) (SSOPlugin, error)

var (
	registryMu sync.RWMutex
	registry   = make(map[string]Factory)
)

// Register registers a named SSOPlugin factory for configuration-driven selection.
func Register(name string, factory Factory) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" || factory == nil {
		return
	}
	registryMu.Lock()
	registry[key] = factory
	registryMu.Unlock()
}

// Create instantiates a registered SSOPlugin by name using the given options.
func Create(name string, options map[string]string) (SSOPlugin, error) {
	key := strings.ToLower(strings.TrimSpace(name))
	registryMu.RLock()
	factory, ok := registry[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown sso plugin %q (registered: %s)", name, strings.Join(ListRegistered(), ", "))
	}
	return factory(options)
}

// ListRegistered returns the sorted list of registered SSO plugin names.
func ListRegistered() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for k := range registry {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}
