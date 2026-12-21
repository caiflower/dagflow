package monitor

import (
	"context"

	"github.com/caiflower/dagflow/internal/config"
	"github.com/uptrace/bun"
)

// QueryProvider abstracts time-series metric queries for the Monitor Center.
// Supports both Grafana/Prometheus ("grafana") and zero-TSDB SQL rollup ("builtin").
type QueryProvider interface {
	Name() string
	Configured() bool
	QueryTasks(ctx context.Context, p QueryParams) (*TaskMetricsResponse, error)
	QuerySubtasks(ctx context.Context, p QueryParams) (*SubtaskMetricsResponse, error)
	QueryWorkers(ctx context.Context, p QueryParams) (*WorkerMetricsResponse, error)
}

// NewQueryProvider constructs the configured QueryProvider implementation.
func NewQueryProvider(cfg config.MonitorConfig, db *bun.DB, tables ...BuiltinTableConfig) QueryProvider {
	norm := cfg.Normalized()
	switch norm.Provider {
	case "builtin":
		var tableCfg BuiltinTableConfig
		if len(tables) > 0 {
			tableCfg = tables[0]
		}
		return NewBuiltInQueryProviderWithTables(db, tableCfg)
	default:
		return NewGrafanaQueryProvider(norm.Grafana)
	}
}
