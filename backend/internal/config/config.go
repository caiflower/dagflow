/*
 * Copyright 2026 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	globalconfig "github.com/caiflower/common-tools/global/config"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
)

// DefaultConfig 基础设施配置（由 etc/default.yaml 加载，含 redis 字段）
var DefaultConfig globalconfig.DefaultConfig

// Config 业务配置（由 etc/config.yaml 加载）
type Config struct {
	GoMaxProcs    int            `yaml:"go_max_procs" json:"go_max_procs"`
	RedisEmbedded bool           `yaml:"redis_embedded" json:"redis_embedded"`
	GRPC          GRPCConfig        `yaml:"grpc" json:"grpc"`
	Tables        TablesConfig      `yaml:"tables" json:"tables"`
	RedisKeys     RedisKeysConfig   `yaml:"redis_keys" json:"redis_keys"`
	Retry         RetryConfig       `yaml:"retry" json:"retry"`
	Dispatch      DispatchConfig    `yaml:"dispatch" json:"dispatch"`
	Storage       StorageConfig     `yaml:"storage" json:"storage"`
	Backup        BackupConfig      `yaml:"backup" json:"backup"`
	KafkaSubmit   KafkaSubmitConfig `yaml:"kafka_submit" json:"kafka_submit"`
	Monitor       MonitorConfig     `yaml:"monitor" json:"monitor"`
	Auth          AuthConfig        `yaml:"auth" json:"auth"`
	Script        ScriptConfig      `yaml:"script" json:"script"`
}

// ScriptConfig configures the in-process goja JavaScript sandbox and encrypted env var decryption.
type ScriptConfig struct {
	Enabled          *bool         `yaml:"enabled" json:"enabled"`
	MaxTimeout       time.Duration `yaml:"max_timeout" json:"max_timeout"`
	MaxConcurrency   int           `yaml:"max_concurrency" json:"max_concurrency"`
	MaxLogBytes      int           `yaml:"max_log_bytes" json:"max_log_bytes"`
	EnvMasterKey     string        `yaml:"env_master_key" json:"env_master_key"`
	AllowHTTP        *bool         `yaml:"allow_http" json:"allow_http"`
	AllowPrivateHTTP bool          `yaml:"allow_private_http" json:"allow_private_http"`
	AllowedHTTPHosts []string      `yaml:"allowed_http_hosts" json:"allowed_http_hosts"`
	HTTPMaxRespBytes int64         `yaml:"http_max_resp_bytes" json:"http_max_resp_bytes"`
}

// Normalized returns a copy of ScriptConfig with env overrides and defaults applied.
func (c ScriptConfig) Normalized() ScriptConfig {
	res := c
	enabled := true
	if res.Enabled != nil {
		enabled = *res.Enabled
	}
	if v, ok := lookupEnvBool("DAGFLOW_SCRIPT_ENABLED"); ok {
		enabled = v
	}
	res.Enabled = &enabled

	allowHTTP := true
	if res.AllowHTTP != nil {
		allowHTTP = *res.AllowHTTP
	}
	if v, ok := lookupEnvBool("DAGFLOW_SCRIPT_ALLOW_HTTP"); ok {
		allowHTTP = v
	}
	res.AllowHTTP = &allowHTTP

	if v, ok := lookupEnvBool("DAGFLOW_SCRIPT_ALLOW_PRIVATE_HTTP"); ok {
		res.AllowPrivateHTTP = v
	}
	if res.MaxTimeout <= 0 {
		res.MaxTimeout = 60 * time.Second
	}
	if res.MaxConcurrency <= 0 {
		res.MaxConcurrency = 32
	}
	if res.MaxLogBytes <= 0 {
		res.MaxLogBytes = 16 * 1024
	}
	if res.HTTPMaxRespBytes <= 0 {
		res.HTTPMaxRespBytes = 1 << 20
	}
	res.EnvMasterKey = resolveEnvValue("DAGFLOW_SCRIPT_ENV_MASTER_KEY", res.EnvMasterKey)
	return res
}

// AuthConfig configures authentication, authorization, local admin bootstrap, and SSO plugins.
type AuthConfig struct {
	Enabled     bool            `yaml:"enabled" json:"enabled"`
	SessionTTL  time.Duration   `yaml:"session_ttl" json:"session_ttl"`
	SKMasterKey string          `yaml:"sk_master_key" json:"sk_master_key"`
	Admin       AdminAuthConfig `yaml:"admin" json:"admin"`
	SSO         SSOAuthConfig   `yaml:"sso" json:"sso"`
}

// AdminAuthConfig configures the sole built-in local administrator account.
type AdminAuthConfig struct {
	Username     string `yaml:"username" json:"username"`
	InitPassword string `yaml:"init_password" json:"init_password"`
}

// SSOAuthConfig configures the pluggable SSO provider and its options.
type SSOAuthConfig struct {
	Enabled     bool              `yaml:"enabled" json:"enabled"`
	Provider    string            `yaml:"provider" json:"provider"`
	DisplayName string            `yaml:"display_name" json:"display_name"`
	Options     map[string]string `yaml:"options" json:"options"`
}

// Normalized returns a copy of AuthConfig with env overrides, ${VAR} expansion, and defaults applied.
func (c AuthConfig) Normalized() AuthConfig {
	res := c
	if v, ok := lookupEnvBool("DAGFLOW_AUTH_ENABLED"); ok {
		res.Enabled = v
	}
	if rawTTL := strings.TrimSpace(os.Getenv("DAGFLOW_AUTH_SESSION_TTL")); rawTTL != "" {
		if parsed, err := time.ParseDuration(rawTTL); err == nil && parsed > 0 {
			res.SessionTTL = parsed
		}
	}
	if res.SessionTTL <= 0 {
		res.SessionTTL = 24 * time.Hour
	}

	res.SKMasterKey = resolveEnvValue("DAGFLOW_AUTH_SK_MASTER_KEY", res.SKMasterKey)
	res.Admin.Username = resolveEnvValue("DAGFLOW_AUTH_ADMIN_USERNAME", res.Admin.Username)
	if res.Admin.Username == "" {
		res.Admin.Username = "admin"
	}
	res.Admin.InitPassword = resolveEnvValue("DAGFLOW_AUTH_ADMIN_INIT_PASSWORD", res.Admin.InitPassword)

	if v, ok := lookupEnvBool("DAGFLOW_AUTH_SSO_ENABLED"); ok {
		res.SSO.Enabled = v
	}
	res.SSO.Provider = strings.ToLower(resolveEnvValue("DAGFLOW_AUTH_SSO_PROVIDER", res.SSO.Provider))
	res.SSO.DisplayName = resolveEnvValue("DAGFLOW_AUTH_SSO_DISPLAY_NAME", res.SSO.DisplayName)
	if res.SSO.DisplayName == "" {
		res.SSO.DisplayName = "SSO 登录"
	}

	opts := make(map[string]string, len(c.SSO.Options)+4)
	for k, v := range c.SSO.Options {
		opts[k] = strings.TrimSpace(os.ExpandEnv(v))
	}
	for envKey, optKey := range map[string]string{
		"DAGFLOW_AUTH_SSO_ISSUER_URL":    "issuer_url",
		"DAGFLOW_AUTH_SSO_CLIENT_ID":     "client_id",
		"DAGFLOW_AUTH_SSO_CLIENT_SECRET": "client_secret",
		"DAGFLOW_AUTH_SSO_REDIRECT_URL":  "redirect_url",
	} {
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			opts[optKey] = v
		}
	}
	res.SSO.Options = opts
	return res
}

func resolveEnvValue(envKey, raw string) string {
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		return v
	}
	return strings.TrimSpace(os.ExpandEnv(raw))
}

func lookupEnvBool(envKey string) (bool, bool) {
	v := strings.TrimSpace(os.Getenv(envKey))
	if v == "" {
		return false, false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, false
	}
	return b, true
}

// MonitorConfig configures observability metrics export and backend dashboard query proxy.
type MonitorConfig struct {
	Enabled          bool                 `yaml:"enabled" json:"enabled"`
	Provider         string               `yaml:"provider" json:"provider"` // "grafana" (default) | "builtin"
	SnapshotInterval time.Duration        `yaml:"snapshot_interval" json:"snapshot_interval"`
	Grafana          GrafanaMonitorConfig `yaml:"grafana" json:"grafana"`
	Builtin          BuiltinMonitorConfig `yaml:"builtin" json:"builtin"`
}

// BuiltinMonitorConfig configures the zero-TSDB in-memory + SQL 1-minute rollup storage.
type BuiltinMonitorConfig struct {
	Enabled       bool          `yaml:"enabled" json:"enabled"`
	FlushInterval time.Duration `yaml:"flush_interval" json:"flush_interval"`
	RetentionDays int           `yaml:"retention_days" json:"retention_days"`
}

// GrafanaMonitorConfig configures server-side Grafana /api/ds/query proxy settings.
type GrafanaMonitorConfig struct {
	BaseURL       string            `yaml:"base_url" json:"base_url"`
	Token         string            `yaml:"token" json:"token"`
	DatasourceUID string            `yaml:"datasource_uid" json:"datasource_uid"`
	ExtraLabels   map[string]string `yaml:"extra_labels" json:"extra_labels"`
	Timeout       time.Duration     `yaml:"timeout" json:"timeout"`
	CacheTTL      time.Duration     `yaml:"cache_ttl" json:"cache_ttl"`
}

// Normalized returns a copy of MonitorConfig with defaults populated.
func (c MonitorConfig) Normalized() MonitorConfig {
	res := c
	if res.Provider == "" {
		res.Provider = "grafana"
	}
	if res.SnapshotInterval <= 0 {
		res.SnapshotInterval = 15 * time.Second
	}
	if res.Grafana.Timeout <= 0 {
		res.Grafana.Timeout = 10 * time.Second
	}
	if res.Grafana.CacheTTL <= 0 {
		res.Grafana.CacheTTL = 10 * time.Second
	}
	if res.Provider == "builtin" {
		res.Builtin.Enabled = true
	}
	if res.Builtin.FlushInterval <= 0 {
		res.Builtin.FlushInterval = 10 * time.Second
	}
	if res.Builtin.RetentionDays <= 0 {
		res.Builtin.RetentionDays = 7
	}
	return res
}

// BackupConfig configures cold-data archiving and archive table partition lifecycle.
type BackupConfig struct {
	Age                    time.Duration `yaml:"age" json:"age"`
	BatchSize              int           `yaml:"batch_size" json:"batch_size"`
	PartitionEnabled       *bool         `yaml:"partition_enabled" json:"partition_enabled"`
	PartitionRetentionDays *int          `yaml:"partition_retention_days" json:"partition_retention_days"`
	PartitionPreCreateDays int           `yaml:"partition_pre_create_days" json:"partition_pre_create_days"`
}

// TaskxBackupConfig converts application backup settings into taskx types.BackupConfig with defaults.
func (c BackupConfig) TaskxBackupConfig(extraTables ...types.PartitionTable) types.BackupConfig {
	age := c.Age
	if age <= 0 {
		age = 24 * time.Hour
	}
	batchSize := c.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	partEnabled := true
	if c.PartitionEnabled != nil {
		partEnabled = *c.PartitionEnabled
	}
	retentionDays := 30
	if c.PartitionRetentionDays != nil {
		retentionDays = *c.PartitionRetentionDays
	}
	preCreateDays := c.PartitionPreCreateDays
	if preCreateDays <= 0 {
		preCreateDays = 7
	}
	return types.BackupConfig{
		Age:                    age,
		BatchSize:              batchSize,
		PartitionEnabled:       partEnabled,
		PartitionRetentionDays: retentionDays,
		PartitionPreCreateDays: preCreateDays,
		ExtraPartitionTables:   extraTables,
	}
}

// KafkaSubmitConfig configures asynchronous flow submission via Kafka consumer.
type KafkaSubmitConfig struct {
	Enabled         bool          `yaml:"enabled" json:"enabled"`
	ConsumerName    string        `yaml:"consumer_name" json:"consumer_name"`
	DLQProducerName string        `yaml:"dlq_producer_name" json:"dlq_producer_name"`
	DLQTopic        string        `yaml:"dlq_topic" json:"dlq_topic"`
	IdempotencyTTL  time.Duration `yaml:"idempotency_ttl" json:"idempotency_ttl"`
	HandleTimeout   time.Duration `yaml:"handle_timeout" json:"handle_timeout"`
}

// Normalized returns a copy of KafkaSubmitConfig with default values populated.
func (c KafkaSubmitConfig) Normalized() KafkaSubmitConfig {
	res := c
	if res.ConsumerName == "" {
		res.ConsumerName = "dagflow-task-submit"
	}
	if res.DLQTopic == "" {
		res.DLQTopic = "dagflow.task.submit.dlq"
	}
	if res.IdempotencyTTL <= 0 {
		res.IdempotencyTTL = 30 * time.Second
	}
	if res.HandleTimeout <= 0 {
		res.HandleTimeout = 30 * time.Second
	}
	return res
}

// StorageConfig configures taskx DAO storage backend ("sql" or "both") and cache parameters.
type StorageConfig struct {
	Backend         string        `yaml:"backend" json:"backend"`
	RedisKeyPrefix  string        `yaml:"redis_key_prefix" json:"redis_key_prefix"`
	TerminalTTL     time.Duration `yaml:"terminal_ttl" json:"terminal_ttl"`
	DegradeCooldown time.Duration `yaml:"degrade_cooldown" json:"degrade_cooldown"`
	WarmupLockTTL   time.Duration `yaml:"warmup_lock_ttl" json:"warmup_lock_ttl"`
	WarmupBatchSize int           `yaml:"warmup_batch_size" json:"warmup_batch_size"`
}

// TaskxRedisKeys resolves taskx Redis key settings using unified RedisKeysConfig,
// falling back to legacy Storage.RedisKeyPrefix when RedisKeys.Taskx is unset.
func (c Config) TaskxRedisKeys(shardCount int) *redisd.KeyConfig {
	rk := c.RedisKeys.Normalized(c.Storage.RedisKeyPrefix)
	return (&redisd.KeyConfig{
		Prefix:     rk.Taskx,
		ShardCount: shardCount,
	}).Normalize()
}

// ResolvedRedisKeys returns normalized Redis key prefixes across all modules.
func (c Config) ResolvedRedisKeys() RedisKeysConfig {
	return c.RedisKeys.Normalized(c.Storage.RedisKeyPrefix)
}

// RedisKeysConfig configures Redis key prefixes for all DAGFlow modules.
// Prefix is prepended as a namespace to any empty sub-prefix field.
type RedisKeysConfig struct {
	Prefix     string `yaml:"prefix" json:"prefix"`
	Taskx      string `yaml:"taskx" json:"taskx"`
	Node       string `yaml:"node" json:"node"`
	Func       string `yaml:"func" json:"func"`
	SubmitIdem string `yaml:"submit_idem" json:"submit_idem"`
	Auth       string `yaml:"auth" json:"auth"`
}

// Normalized resolves all Redis key prefixes by applying Prefix (and optional legacyTaskxPrefix)
// to empty fields, trimming leading/trailing colons.
func (c RedisKeysConfig) Normalized(legacyTaskxPrefix ...string) RedisKeysConfig {
	trimColons := func(s string) string {
		for len(s) > 0 && s[0] == ':' {
			s = s[1:]
		}
		for len(s) > 0 && s[len(s)-1] == ':' {
			s = s[:len(s)-1]
		}
		return s
	}

	res := RedisKeysConfig{
		Prefix:     trimColons(c.Prefix),
		Taskx:      trimColons(c.Taskx),
		Node:       trimColons(c.Node),
		Func:       trimColons(c.Func),
		SubmitIdem: trimColons(c.SubmitIdem),
		Auth:       trimColons(c.Auth),
	}

	var legacyTaskx string
	if len(legacyTaskxPrefix) > 0 {
		legacyTaskx = trimColons(legacyTaskxPrefix[0])
	}

	if res.Taskx == "" {
		switch {
		case legacyTaskx != "":
			res.Taskx = legacyTaskx
		case res.Prefix != "":
			res.Taskx = res.Prefix + ":taskx"
		default:
			res.Taskx = redisd.DefaultKeyPrefix
		}
	}

	appPrefix := res.Prefix
	if appPrefix == "" {
		appPrefix = "dagflow"
	}
	if res.Node == "" {
		res.Node = appPrefix + ":node"
	}
	if res.Func == "" {
		res.Func = appPrefix + ":func"
	}
	if res.SubmitIdem == "" {
		res.SubmitIdem = appPrefix + ":submit:idem"
	}
	if res.Auth == "" {
		res.Auth = appPrefix + ":auth"
	}
	return res
}

// TaskxRedisKeys converts storage Redis key settings into redisd.KeyConfig.
func (c StorageConfig) TaskxRedisKeys(shardCount int) *redisd.KeyConfig {
	return (&redisd.KeyConfig{
		Prefix:     c.RedisKeyPrefix,
		ShardCount: shardCount,
	}).Normalize()
}

// TaskxCacheConfig converts storage cache settings into cached.CacheConfig.
func (c StorageConfig) TaskxCacheConfig() *cached.CacheConfig {
	return (&cached.CacheConfig{
		TerminalTTL:     c.TerminalTTL,
		DegradeCooldown: c.DegradeCooldown,
		WarmupLockTTL:   c.WarmupLockTTL,
		WarmupBatchSize: c.WarmupBatchSize,
	}).Normalize()
}

// DispatchConfig configures taskx task dispatching mode and sharding parameters.
type DispatchConfig struct {
	Mode           string `yaml:"mode" json:"mode"`
	ShardCount     int    `yaml:"shard_count" json:"shard_count"`
	Worker         int    `yaml:"worker" json:"worker"`
	ScanBatchLimit int    `yaml:"scan_batch_limit" json:"scan_batch_limit"`
}

// RetryConfig configures default subtask retry behavior for DAG executions.
type RetryConfig struct {
	DefaultRetry         int8  `yaml:"default_retry" json:"default_retry"`
	DefaultRetryInterval int32 `yaml:"default_retry_interval" json:"default_retry_interval"`
}

// TablesConfig configures physical SQL table names with an optional shared prefix.
type TablesConfig struct {
	Prefix               string `yaml:"prefix" json:"prefix"`
	Flow                 string `yaml:"flow" json:"flow"`
	ExecutionRecord      string `yaml:"execution_record" json:"execution_record"`
	Task                 string `yaml:"task" json:"task"`
	Subtask              string `yaml:"subtask" json:"subtask"`
	TaskBak              string `yaml:"task_bak" json:"task_bak"`
	SubtaskBak           string `yaml:"subtask_bak" json:"subtask_bak"`
	TaskEdge             string `yaml:"task_edge" json:"task_edge"`
	TaskEdgeArchive      string `yaml:"task_edge_archive" json:"task_edge_archive"`
	MonitorTaskBucket    string `yaml:"monitor_task_bucket" json:"monitor_task_bucket"`
	MonitorSubtaskBucket string `yaml:"monitor_subtask_bucket" json:"monitor_subtask_bucket"`
	MonitorWorkerBucket  string `yaml:"monitor_worker_bucket" json:"monitor_worker_bucket"`
	SysUser              string `yaml:"sys_user" json:"sys_user"`
	SysGroup             string `yaml:"sys_group" json:"sys_group"`
	SysRole              string `yaml:"sys_role" json:"sys_role"`
	SysRoleMenu          string `yaml:"sys_role_menu" json:"sys_role_menu"`
	SysUserGroup         string `yaml:"sys_user_group" json:"sys_user_group"`
	SysAccessKey         string `yaml:"sys_access_key" json:"sys_access_key"`
	GroupEnvVar          string `yaml:"group_env_var" json:"group_env_var"`
}

// Normalized resolves all physical table names by applying Prefix to empty fields.
func (c TablesConfig) Normalized() TablesConfig {
	taskxTables := c.TaskxTables().Normalize()
	res := c
	if res.Flow == "" {
		res.Flow = res.Prefix + "flow"
	}
	if res.ExecutionRecord == "" {
		res.ExecutionRecord = res.Prefix + "execution_record"
	}
	res.Task = taskxTables.Task
	res.Subtask = taskxTables.Subtask
	res.TaskBak = taskxTables.TaskBak
	res.SubtaskBak = taskxTables.SubtaskBak
	res.TaskEdge = taskxTables.TaskEdge
	res.TaskEdgeArchive = taskxTables.TaskEdgeArchive
	if res.MonitorTaskBucket == "" {
		res.MonitorTaskBucket = res.Prefix + "monitor_task_bucket"
	}
	if res.MonitorSubtaskBucket == "" {
		res.MonitorSubtaskBucket = res.Prefix + "monitor_subtask_bucket"
	}
	if res.MonitorWorkerBucket == "" {
		res.MonitorWorkerBucket = res.Prefix + "monitor_worker_bucket"
	}
	if res.SysUser == "" {
		res.SysUser = res.Prefix + "sys_user"
	}
	if res.SysGroup == "" {
		res.SysGroup = res.Prefix + "sys_group"
	}
	if res.SysRole == "" {
		res.SysRole = res.Prefix + "sys_role"
	}
	if res.SysRoleMenu == "" {
		res.SysRoleMenu = res.Prefix + "sys_role_menu"
	}
	if res.SysUserGroup == "" {
		res.SysUserGroup = res.Prefix + "sys_user_group"
	}
	if res.SysAccessKey == "" {
		res.SysAccessKey = res.Prefix + "sys_access_key"
	}
	if res.GroupEnvVar == "" {
		res.GroupEnvVar = res.Prefix + "group_env_var"
	}
	return res
}

// TaskxTables converts the taskx-related table settings into sqld.TableConfig.
func (c TablesConfig) TaskxTables() *sqld.TableConfig {
	return (&sqld.TableConfig{
		Prefix:          c.Prefix,
		Task:            c.Task,
		Subtask:         c.Subtask,
		TaskBak:         c.TaskBak,
		SubtaskBak:      c.SubtaskBak,
		TaskEdge:        c.TaskEdge,
		TaskEdgeArchive: c.TaskEdgeArchive,
	}).Normalize()
}

// GRPCConfig gRPC 服务配置
type GRPCConfig struct {
	Port int `yaml:"port" json:"port"`
}

// Prop 业务配置实例
var Prop Config

// InitConfig 加载配置文件
func InitConfig() {
	if err := globalconfig.LoadDefaultConfig(&DefaultConfig); err != nil {
		panic("failed to load default config: " + err.Error())
	}
	if err := globalconfig.LoadYamlFile("config.yaml", &Prop); err != nil {
		panic("failed to load config.yaml: " + err.Error())
	}
}
