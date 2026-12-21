package monitor

import (
	"context"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/web/app"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/service"
)

// Handler serves the /api/v1/monitor/* HTTP endpoints backed by a pluggable QueryProvider.
type Handler struct {
	cfg      config.MonitorConfig
	provider QueryProvider
	flowSvc  *service.FlowService
	nodeReg  *noderegistry.NodeRegistry
}

// NewHandler creates a monitor HTTP handler.
func NewHandler(cfg config.MonitorConfig, provider QueryProvider, flowSvc *service.FlowService, nodeReg *noderegistry.NodeRegistry) *Handler {
	return &Handler{
		cfg:      cfg.Normalized(),
		provider: provider,
		flowSvc:  flowSvc,
		nodeReg:  nodeReg,
	}
}

// GetConfig returns monitor status and available filter options (flows, funcs, nodes).
func (h *Handler) GetConfig(ctx context.Context, reqCtx *app.RequestContext) {
	resp := MonitorConfigResponse{
		Enabled:    h.cfg.Enabled,
		Provider:   h.provider.Name(),
		Configured: h.provider.Configured(),
		Flows:      []string{},
		Funcs:      []string{},
		Nodes:      []string{},
	}
	if !resp.Configured {
		if resp.Provider == "builtin" {
			resp.Message = "Built-in monitor database is not initialized."
		} else {
			resp.Message = "Grafana data source is not configured in config.yaml (monitor.grafana.base_url / datasource_uid). Live worker snapshot is still available."
		}
	}

	if h.flowSvc != nil {
		if flows, _, err := h.flowSvc.List(ctx, &service.ListFlowReq{Page: 1, PageSize: 200}); err == nil {
			seen := make(map[string]struct{}, len(flows))
			for _, f := range flows {
				if f.Name != "" {
					if _, ok := seen[f.Name]; !ok {
						seen[f.Name] = struct{}{}
						resp.Flows = append(resp.Flows, f.Name)
					}
				}
			}
			sort.Strings(resp.Flows)
		}
	}

	if h.nodeReg != nil {
		if nodesResp, err := h.nodeReg.ListNodes(ctx, &pb.ListNodesRequest{}); err == nil {
			funcSet := make(map[string]struct{})
			for _, n := range nodesResp.GetItems() {
				resp.Nodes = append(resp.Nodes, n.GetNodeId())
				for _, fn := range n.GetFunctions() {
					funcSet[fn] = struct{}{}
				}
			}
			for fn := range funcSet {
				resp.Funcs = append(resp.Funcs, fn)
			}
			sort.Strings(resp.Nodes)
			sort.Strings(resp.Funcs)
		}
	}

	reqCtx.JSON(http.StatusOK, resp)
}

// GetTaskMetrics serves Task-dimension metrics (queue time, exec time, concurrency, throughput).
func (h *Handler) GetTaskMetrics(ctx context.Context, reqCtx *app.RequestContext) {
	params := parseQueryParams(reqCtx)
	res, err := h.provider.QueryTasks(ctx, params)
	if err != nil {
		logger.Warnf("[Monitor] QueryTasks (%s) failed: %v", h.provider.Name(), err)
		reqCtx.JSON(http.StatusOK, &TaskMetricsResponse{
			Configured: h.provider.Configured(),
			Provider:   h.provider.Name(),
			Warning:    sanitizeClientWarning(h.provider.Name()),
		})
		return
	}
	reqCtx.JSON(http.StatusOK, res)
}

// GetSubtaskMetrics serves Subtask-dimension metrics (queue time, exec time, concurrency, busy requeues).
func (h *Handler) GetSubtaskMetrics(ctx context.Context, reqCtx *app.RequestContext) {
	params := parseQueryParams(reqCtx)
	res, err := h.provider.QuerySubtasks(ctx, params)
	if err != nil {
		logger.Warnf("[Monitor] QuerySubtasks (%s) failed: %v", h.provider.Name(), err)
		reqCtx.JSON(http.StatusOK, &SubtaskMetricsResponse{
			Configured: h.provider.Configured(),
			Provider:   h.provider.Name(),
			Warning:    sanitizeClientWarning(h.provider.Name()),
		})
		return
	}
	reqCtx.JSON(http.StatusOK, res)
}

// GetWorkerMetrics serves RemoteFunc Worker metrics, always enriched with live NodeRegistry snapshots.
func (h *Handler) GetWorkerMetrics(ctx context.Context, reqCtx *app.RequestContext) {
	params := parseQueryParams(reqCtx)
	res, err := h.provider.QueryWorkers(ctx, params)
	var out WorkerMetricsResponse
	if err != nil {
		logger.Warnf("[Monitor] QueryWorkers (%s) failed: %v", h.provider.Name(), err)
		out = WorkerMetricsResponse{
			Configured: h.provider.Configured(),
			Provider:   h.provider.Name(),
			Warning:    sanitizeClientWarning(h.provider.Name()),
		}
	} else if res != nil {
		// Copy struct before overlaying live NodeRegistry snapshot so cached responses are never mutated concurrently.
		out = *res
	}

	// Always overlay live NodeRegistry snapshot so Worker status works even without Grafana.
	if h.nodeReg != nil {
		if nodesResp, nerr := h.nodeReg.ListNodes(ctx, &pb.ListNodesRequest{}); nerr == nil {
			var filtered []WorkerNodeStatus
			var onlineCount int
			var totalActive, totalMax int32
			for _, n := range nodesResp.GetItems() {
				if params.NodeID != "" && n.GetNodeId() != params.NodeID {
					continue
				}
				if params.FuncName != "" && !containsString(n.GetFunctions(), params.FuncName) {
					continue
				}
				ws := WorkerNodeStatus{
					NodeID:             n.GetNodeId(),
					Address:            n.GetAddress(),
					Status:             n.GetStatus(),
					LastHeartbeat:      n.GetLastHeartbeat(),
					Functions:          n.GetFunctions(),
					ActiveCount:        n.GetActiveCount(),
					MaxConcurrency:     n.GetMaxConcurrency(),
					FuncActiveCounts:   n.GetFuncActiveCounts(),
					FuncMaxConcurrency: n.GetFuncMaxConcurrency(),
				}
				filtered = append(filtered, ws)
				if ws.Status == "online" {
					onlineCount++
					totalActive += ws.ActiveCount
					totalMax += ws.MaxConcurrency
				}
			}
			sort.Slice(filtered, func(i, j int) bool {
				return filtered[i].NodeID < filtered[j].NodeID
			})
			out.Nodes = filtered
			out.Summary.TotalNodes = len(filtered)
			out.Summary.OnlineNodes = onlineCount
			out.Summary.OfflineNodes = len(filtered) - onlineCount
			out.Summary.TotalActive = totalActive
			out.Summary.TotalMax = totalMax
			if totalMax > 0 {
				out.Summary.SaturationPct = (float64(totalActive) / float64(totalMax)) * 100
			}
		}
	}

	reqCtx.JSON(http.StatusOK, &out)
}

func sanitizeClientWarning(provider string) string {
	return "failed to query metrics from " + provider + " provider; check server logs for details"
}

func queryString(reqCtx *app.RequestContext, key string) string {
	params := reqCtx.GetParams()
	if vals, ok := params[key]; ok && len(vals) > 0 {
		return strings.TrimSpace(vals[0])
	}
	return ""
}

func parseQueryParams(reqCtx *app.RequestContext) QueryParams {
	now := time.Now()
	rangeStr := queryString(reqCtx, "range")
	dur := parseRangeDuration(rangeStr)
	to := now
	from := now.Add(-dur)

	if fromMs, err := strconv.ParseInt(queryString(reqCtx, "from"), 10, 64); err == nil && fromMs > 0 {
		from = time.UnixMilli(fromMs)
	}
	if toMs, err := strconv.ParseInt(queryString(reqCtx, "to"), 10, 64); err == nil && toMs > 0 {
		to = time.UnixMilli(toMs)
	}
	if !to.After(from) {
		to = now
		from = now.Add(-time.Hour)
	}

	step := autoStep(to.Sub(from))
	if stepSec, err := strconv.Atoi(queryString(reqCtx, "step")); err == nil && stepSec >= 5 {
		step = time.Duration(stepSec) * time.Second
	}

	return QueryParams{
		From:        from,
		To:          to,
		Step:        step,
		FlowName:    queryString(reqCtx, "flow"),
		SubtaskName: queryString(reqCtx, "subtask"),
		Protocol:    queryString(reqCtx, "protocol"),
		FuncName:    queryString(reqCtx, "func"),
		NodeID:      queryString(reqCtx, "node"),
	}
}

func parseRangeDuration(s string) time.Duration {
	switch s {
	case "15m":
		return 15 * time.Minute
	case "1h", "":
		return time.Hour
	case "6h":
		return 6 * time.Hour
	case "24h", "1d":
		return 24 * time.Hour
	case "7d":
		return 7 * 24 * time.Hour
	default:
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			return d
		}
		return time.Hour
	}
}

func autoStep(window time.Duration) time.Duration {
	switch {
	case window <= 30*time.Minute:
		return 15 * time.Second
	case window <= 2*time.Hour:
		return 30 * time.Second
	case window <= 12*time.Hour:
		return 2 * time.Minute
	case window <= 48*time.Hour:
		return 5 * time.Minute
	default:
		return 30 * time.Minute
	}
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}
