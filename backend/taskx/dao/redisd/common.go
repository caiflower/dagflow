package redisd

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	stdjson "encoding/json"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/caiflower/common-tools/pkg/json"
	v2 "github.com/caiflower/common-tools/redis/v2"
)

// Default key prefix and shard count for all taskx Redis keys.
const (
	DefaultKeyPrefix  = "taskx"
	DefaultShardCount = 256
)

const (
	compressedValuePrefix = "dfgz1:"
	compressionMinBytes   = 128
)

// KeyConfig holds configurable key prefix and shard count for Redis storage.
type KeyConfig struct {
	Prefix     string `yaml:"prefix" json:"prefix"`
	ShardCount int    `yaml:"shardCount" json:"shardCount"`
}

func DefaultKeyConfig() *KeyConfig {
	return &KeyConfig{Prefix: DefaultKeyPrefix, ShardCount: DefaultShardCount}
}

func (c *KeyConfig) Normalize() *KeyConfig {
	if c == nil {
		return DefaultKeyConfig()
	}
	res := *c
	if res.Prefix == "" {
		res.Prefix = DefaultKeyPrefix
	}
	if res.ShardCount <= 0 {
		res.ShardCount = DefaultShardCount
	}
	return &res
}

// keyBuilder constructs Redis keys with the configured prefix.
type keyBuilder struct {
	prefix     string
	shardCount int
}

func newKeyBuilder(cfg *KeyConfig) *keyBuilder {
	norm := cfg.Normalize()
	return &keyBuilder{prefix: norm.Prefix, shardCount: norm.ShardCount}
}

// --- Entity keys (Hash) ---

func (k *keyBuilder) taskKey(id string) string {
	return TaskKey(k.prefix, id)
}

func (k *keyBuilder) subtaskKey(id string) string {
	return SubtaskKey(k.prefix, id)
}

// --- Index keys (Sorted Set / Set) ---

func (k *keyBuilder) todoShardSetKey(shardID int32) string {
	return TodoShardSetKey(k.prefix, shardID)
}

func (k *keyBuilder) subtaskIndexKey(taskID string) string {
	return SubtaskIndexKey(k.prefix, taskID)
}

func (k *keyBuilder) edgeIndexKey(taskID string) string {
	return EdgeIndexKey(k.prefix, taskID)
}

// --- Serialization helpers ---

// encodeStoredValue compresses large string payloads with gzip+base64 for safe Redis/Lua transport.
func encodeStoredValue(s string) string {
	if len(s) < compressionMinBytes || strings.HasPrefix(s, compressedValuePrefix) {
		return s
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return s
	}
	if _, err := zw.Write([]byte(s)); err != nil {
		_ = zw.Close()
		return s
	}
	if err := zw.Close(); err != nil {
		return s
	}
	encoded := compressedValuePrefix + base64.StdEncoding.EncodeToString(buf.Bytes())
	if len(encoded) >= len(s) {
		return s
	}
	return encoded
}

// decodeStoredValue transparently restores values compressed by encodeStoredValue; legacy plaintext passes through.
func decodeStoredValue(s string) string {
	if !strings.HasPrefix(s, compressedValuePrefix) {
		return s
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, compressedValuePrefix))
	if err != nil {
		return s
	}
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return s
	}
	defer zr.Close()
	out, err := io.ReadAll(zr)
	if err != nil {
		return s
	}
	return string(out)
}

// encodeHashPairs compresses string values in alternating field/value HSET arguments.
func encodeHashPairs(kvPairs []interface{}) []interface{} {
	out := make([]interface{}, len(kvPairs))
	copy(out, kvPairs)
	for i := 1; i < len(out); i += 2 {
		if s, ok := out[i].(string); ok {
			out[i] = encodeStoredValue(s)
		}
	}
	return out
}

// toHash converts a struct to map[string]string suitable for Redis HSET.
// Uses JSON marshal → map → string values pipeline.
// JSON string values are unquoted for natural Redis storage and CAS comparison.
func toHash(v interface{}) (map[string]string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("toHash marshal: %w", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("toHash unmarshal raw: %w", err)
	}
	result := make(map[string]string, len(raw))
	for k, v := range raw {
		s := string(v)
		// Unquote JSON strings for natural Redis storage (enables direct CAS comparison)
		if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
			var unquoted string
			if err := json.Unmarshal(v, &unquoted); err == nil {
				s = unquoted
			}
		}
		result[k] = encodeStoredValue(s)
	}
	return result, nil
}

// fromHash reconstructs a struct from a Redis HGETALL result map.
// Uses struct field types to determine how to interpret Redis string values.
func fromHash(m map[string]string, v interface{}) error {
	// Build JSON tag → field kind map from struct type
	tagMap := buildTagMap(v)

	raw := make(map[string]json.RawMessage, len(m))
	for k, val := range m {
		kind := tagMap[k]
		raw[k] = valueToJSON(decodeStoredValue(val), kind)
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("fromHash marshal raw: %w", err)
	}
	return json.Unmarshal(data, v)
}

var tagMapCache sync.Map

// buildTagMap returns a cached map of json tag name → reflect.Kind for the struct type.
func buildTagMap(v interface{}) map[string]reflect.Kind {
	t := reflect.TypeOf(v)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if cached, ok := tagMapCache.Load(t); ok {
		return cached.(map[string]reflect.Kind)
	}
	result := make(map[string]reflect.Kind)
	if t.Kind() != reflect.Struct {
		return result
	}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}
		// Handle json:"name,omitempty"
		name := tag
		for j := 0; j < len(tag); j++ {
			if tag[j] == ',' {
				name = tag[:j]
				break
			}
		}
		result[name] = f.Type.Kind()
	}
	tagMapCache.Store(t, result)
	return result
}

// valueToJSON converts a Redis string value to a json.RawMessage based on the target kind.
func valueToJSON(val string, kind reflect.Kind) json.RawMessage {
	if val == "" {
		// Empty string → null for non-string types, empty string for string
		if kind == reflect.String || kind == reflect.Invalid {
			return json.RawMessage(`""`)
		}
		return json.RawMessage(`null`)
	}

	switch kind {
	case reflect.String:
		// Always quote as JSON string
		quoted, _ := json.Marshal(val)
		return quoted
	case reflect.Bool:
		if val == "true" || val == "false" {
			return json.RawMessage(val)
		}
		return json.RawMessage(`false`)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if _, err := strconv.ParseInt(val, 10, 64); err == nil {
			return json.RawMessage(val)
		}
		return json.RawMessage(`0`)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if _, err := strconv.ParseUint(val, 10, 64); err == nil {
			return json.RawMessage(val)
		}
		return json.RawMessage(`0`)
	case reflect.Float32, reflect.Float64:
		if _, err := strconv.ParseFloat(val, 64); err == nil {
			return json.RawMessage(val)
		}
		return json.RawMessage(`0`)
	case reflect.Struct:
		// For struct types (like basic.Time), check if it's a valid JSON literal
		if isValidJSONLiteral(val) {
			return json.RawMessage(val)
		}
		// Quote as string (e.g. time format strings)
		quoted, _ := json.Marshal(val)
		return quoted
	default:
		// Unknown kind: try as JSON literal, fallback to quoted string
		if isValidJSONLiteral(val) {
			return json.RawMessage(val)
		}
		quoted, _ := json.Marshal(val)
		return quoted
	}
}

// isValidJSONLiteral checks if s is a valid JSON value (number, bool, null, object, array, or quoted string).
func isValidJSONLiteral(s string) bool {
	if len(s) == 0 {
		return false
	}
	switch s[0] {
	case '"', '{', '[', 't', 'f', 'n':
		return stdjson.Valid([]byte(s))
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return stdjson.Valid([]byte(s))
	}
	return false
}

// parseInt parses a string to int, returning 0 on error.
func parseInt(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

// parseInt32 parses a string to int32, returning 0 on error.
func parseInt32(s string) int32 {
	n, _ := strconv.ParseInt(s, 10, 32)
	return int32(n)
}

// cmd returns the redis Cmdable with key prefix support.
func cmd(client v2.RedisClient) v2.Cmdable {
	return client.Cmd()
}

// --- Public key builders for external use (e.g., redisBackupManager) ---

func TaskKey(prefix, id string) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return fmt.Sprintf("%s:task:{%s}", prefix, id)
}

func SubtaskKey(prefix, id string) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return fmt.Sprintf("%s:subtask:{%s}", prefix, id)
}

func TodoShardSetKey(prefix string, shardID int32) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return fmt.Sprintf("%s:todo:shard:%d", prefix, shardID)
}

func SubtaskIndexKey(prefix, taskID string) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return fmt.Sprintf("%s:task:{%s}:subtasks", prefix, taskID)
}

func EdgeIndexKey(prefix, taskID string) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return fmt.Sprintf("%s:task:{%s}:edges", prefix, taskID)
}
