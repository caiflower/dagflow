package cached

import "time"

const (
	DefaultTerminalTTL     = 5 * time.Minute
	DefaultDegradeCooldown = 5 * time.Second
	DefaultWarmupLockTTL   = 30 * time.Second
	DefaultWarmupBatchSize = 500
)

// CacheConfig configures cache behavior for the combined redisd + sqld ("both") mode.
type CacheConfig struct {
	TerminalTTL     time.Duration `yaml:"terminal_ttl" json:"terminal_ttl"`
	DegradeCooldown time.Duration `yaml:"degrade_cooldown" json:"degrade_cooldown"`
	WarmupLockTTL   time.Duration `yaml:"warmup_lock_ttl" json:"warmup_lock_ttl"`
	WarmupBatchSize int           `yaml:"warmup_batch_size" json:"warmup_batch_size"`
}

// DefaultCacheConfig returns a CacheConfig populated with sensible defaults.
func DefaultCacheConfig() *CacheConfig {
	return &CacheConfig{
		TerminalTTL:     DefaultTerminalTTL,
		DegradeCooldown: DefaultDegradeCooldown,
		WarmupLockTTL:   DefaultWarmupLockTTL,
		WarmupBatchSize: DefaultWarmupBatchSize,
	}
}

// Normalize returns a copy of CacheConfig with zero or negative fields filled by defaults.
func (c *CacheConfig) Normalize() *CacheConfig {
	if c == nil {
		return DefaultCacheConfig()
	}
	res := *c
	if res.TerminalTTL <= 0 {
		res.TerminalTTL = DefaultTerminalTTL
	}
	if res.DegradeCooldown <= 0 {
		res.DegradeCooldown = DefaultDegradeCooldown
	}
	if res.WarmupLockTTL <= 0 {
		res.WarmupLockTTL = DefaultWarmupLockTTL
	}
	if res.WarmupBatchSize <= 0 {
		res.WarmupBatchSize = DefaultWarmupBatchSize
	}
	return &res
}
