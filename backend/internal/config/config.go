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
	GRPC          GRPCConfig     `yaml:"grpc" json:"grpc"`
	Tables        TablesConfig   `yaml:"tables" json:"tables"`
	Retry         RetryConfig    `yaml:"retry" json:"retry"`
	Dispatch      DispatchConfig    `yaml:"dispatch" json:"dispatch"`
	Storage       StorageConfig     `yaml:"storage" json:"storage"`
	Backup        BackupConfig      `yaml:"backup" json:"backup"`
	KafkaSubmit   KafkaSubmitConfig `yaml:"kafka_submit" json:"kafka_submit"`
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
	Prefix          string `yaml:"prefix" json:"prefix"`
	Flow            string `yaml:"flow" json:"flow"`
	ExecutionRecord string `yaml:"execution_record" json:"execution_record"`
	Task            string `yaml:"task" json:"task"`
	Subtask         string `yaml:"subtask" json:"subtask"`
	TaskBak         string `yaml:"task_bak" json:"task_bak"`
	SubtaskBak      string `yaml:"subtask_bak" json:"subtask_bak"`
	TaskEdge        string `yaml:"task_edge" json:"task_edge"`
	TaskEdgeArchive string `yaml:"task_edge_archive" json:"task_edge_archive"`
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
