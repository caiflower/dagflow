package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/caiflower/dagflow/internal/config"
)

// GrafanaQueryProvider proxies PromQL queries through Grafana's /api/ds/query endpoint.
type GrafanaQueryProvider struct {
	baseURL       string
	token         string
	datasourceUID string
	extraLabels   map[string]string
	httpClient    *http.Client
	cacheTTL      time.Duration

	cacheMu sync.RWMutex
	cache   map[string]cacheEntry
}

type cacheEntry struct {
	expireAt time.Time
	value    any
}

// NewGrafanaQueryProvider creates a Grafana-backed QueryProvider with optional short-TTL caching.
func NewGrafanaQueryProvider(cfg config.GrafanaMonitorConfig) *GrafanaQueryProvider {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	cacheTTL := cfg.CacheTTL
	if cacheTTL <= 0 {
		cacheTTL = 10 * time.Second
	}
	return &GrafanaQueryProvider{
		baseURL:       strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		token:         strings.TrimSpace(os.ExpandEnv(cfg.Token)),
		datasourceUID: strings.TrimSpace(cfg.DatasourceUID),
		extraLabels:   maps.Clone(cfg.ExtraLabels),
		httpClient:    &http.Client{Timeout: timeout},
		cacheTTL:      cacheTTL,
		cache:         make(map[string]cacheEntry),
	}
}

func (g *GrafanaQueryProvider) Name() string { return "grafana" }

func (g *GrafanaQueryProvider) Configured() bool {
	return g.baseURL != "" && g.datasourceUID != ""
}

type grafanaDSQueryRequest struct {
	Queries []grafanaQueryItem `json:"queries"`
	From    string             `json:"from"`
	To      string             `json:"to"`
}

type grafanaQueryItem struct {
	RefID         string            `json:"refId"`
	Datasource    grafanaDatasource `json:"datasource"`
	Expr          string            `json:"expr"`
	Range         bool              `json:"range"`
	Instant       bool              `json:"instant,omitempty"`
	IntervalMs    int64             `json:"intervalMs"`
	MaxDataPoints int64             `json:"maxDataPoints"`
}

type grafanaDatasource struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

type grafanaDSQueryResponse struct {
	Results map[string]grafanaQueryResult `json:"results"`
}

type grafanaQueryResult struct {
	Error  string         `json:"error,omitempty"`
	Status int            `json:"status,omitempty"`
	Frames []grafanaFrame `json:"frames"`
}

type grafanaFrame struct {
	Schema struct {
		Name   string              `json:"name"`
		Fields []grafanaFrameField `json:"fields"`
	} `json:"schema"`
	Data struct {
		Values [][]any `json:"values"`
	} `json:"data"`
}

type grafanaFrameField struct {
	Name   string            `json:"name"`
	Type   string            `json:"type"`
	Labels map[string]string `json:"labels"`
}

func (g *GrafanaQueryProvider) QueryTasks(ctx context.Context, p QueryParams) (*TaskMetricsResponse, error) {
	if !g.Configured() {
		return &TaskMetricsResponse{
			Configured: false,
			Provider:   g.Name(),
			Warning:    "Grafana data source is not configured (set monitor.grafana.base_url and datasource_uid)",
		}, nil
	}

	cacheKey := g.buildCacheKey("tasks", p)
	if cached, ok := g.getCache(cacheKey); ok {
		if resp, ok := cached.(*TaskMetricsResponse); ok {
			return resp, nil
		}
	}

	matcher := g.buildMatcher(map[string]string{"task_name": p.FlowName})
	rateWin := rateWindow(p.Step)

	queries := []grafanaQueryItem{
		g.rangeQuery("queue_p50", fmt.Sprintf(`histogram_quantile(0.50, sum by (le) (rate(dagflow_task_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("queue_p95", fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(dagflow_task_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("queue_p99", fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(dagflow_task_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),

		g.rangeQuery("exec_p50", fmt.Sprintf(`histogram_quantile(0.50, sum by (le) (rate(dagflow_task_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("exec_p95", fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(dagflow_task_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("exec_p99", fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(dagflow_task_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),

		g.rangeQuery("concurrency", fmt.Sprintf(`sum by (state) (dagflow_task_concurrency%s)`, matcher), p),
		g.rangeQuery("throughput", fmt.Sprintf(`sum by (state) (rate(dagflow_task_total%s[%s]))`, matcher, rateWin), p),
		g.instantQuery("completed_by_state", fmt.Sprintf(`sum by (state) (increase(dagflow_task_total%s[%s]))`, matcher, rangeWindow(p.From, p.To)), p),
	}

	raw, err := g.executeBatch(ctx, queries, p)
	if err != nil {
		return nil, err
	}

	resp := &TaskMetricsResponse{
		Configured: true,
		Provider:   g.Name(),
		FromMs:     p.From.UnixMilli(),
		ToMs:       p.To.UnixMilli(),
		QueueDuration: combineNamedSeries(
			extractSeries(raw["queue_p50"], "P50"),
			extractSeries(raw["queue_p95"], "P95"),
			extractSeries(raw["queue_p99"], "P99"),
		),
		ExecDuration: combineNamedSeries(
			extractSeries(raw["exec_p50"], "P50"),
			extractSeries(raw["exec_p95"], "P95"),
			extractSeries(raw["exec_p99"], "P99"),
		),
		Concurrency: extractLabelledSeries(raw["concurrency"], "state"),
		Throughput:  extractLabelledSeries(raw["throughput"], "state"),
	}

	resp.Summary = TaskSummary{
		ActiveConcurrency: latestValueByName(resp.Concurrency, "running"),
		PendingOverdue:    latestValueByName(resp.Concurrency, "pending_overdue"),
		PendingScheduled:  latestValueByName(resp.Concurrency, "pending_scheduled"),
		QueueP95Sec:       latestValueByName(resp.QueueDuration, "P95"),
		ExecP95Sec:        latestValueByName(resp.ExecDuration, "P95"),
	}

	completedSeries := extractLabelledSeries(raw["completed_by_state"], "state")
	succeeded := latestValueByName(completedSeries, "succeeded")
	var totalCompleted float64
	for _, s := range completedSeries {
		totalCompleted += latestPointValue(s.Points)
	}
	resp.Summary.TotalCompleted = totalCompleted
	if totalCompleted > 0 {
		resp.Summary.SuccessRate = (succeeded / totalCompleted) * 100
	}

	g.setCache(cacheKey, resp)
	return resp, nil
}

func (g *GrafanaQueryProvider) QuerySubtasks(ctx context.Context, p QueryParams) (*SubtaskMetricsResponse, error) {
	if !g.Configured() {
		return &SubtaskMetricsResponse{
			Configured: false,
			Provider:   g.Name(),
			Warning:    "Grafana data source is not configured (set monitor.grafana.base_url and datasource_uid)",
		}, nil
	}

	cacheKey := g.buildCacheKey("subtasks", p)
	if cached, ok := g.getCache(cacheKey); ok {
		if resp, ok := cached.(*SubtaskMetricsResponse); ok {
			return resp, nil
		}
	}

	matcher := g.buildMatcher(map[string]string{
		"task_name":    p.FlowName,
		"subtask_name": p.SubtaskName,
		"protocol":     p.Protocol,
	})
	concMatcher := g.buildMatcher(map[string]string{
		"task_name":    p.FlowName,
		"subtask_name": p.SubtaskName,
	})
	baseMatcher := g.buildMatcher(nil)
	rateWin := rateWindow(p.Step)
	win := rangeWindow(p.From, p.To)

	queries := []grafanaQueryItem{
		g.rangeQuery("queue_p50", fmt.Sprintf(`histogram_quantile(0.50, sum by (le) (rate(dagflow_subtask_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("queue_p95", fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(dagflow_subtask_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("queue_p99", fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(dagflow_subtask_queue_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),

		g.rangeQuery("exec_p50", fmt.Sprintf(`histogram_quantile(0.50, sum by (le) (rate(dagflow_subtask_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("exec_p95", fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(dagflow_subtask_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),
		g.rangeQuery("exec_p99", fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(dagflow_subtask_exec_duration_seconds_bucket%s[%s])))`, matcher, rateWin), p),

		g.rangeQuery("concurrency", fmt.Sprintf(`sum by (state) (dagflow_subtask_concurrency%s)`, concMatcher), p),
		g.rangeQuery("busy_requeue", fmt.Sprintf(`sum by (subtask_name) (rate(dagflow_subtask_busy_requeue_total%s[%s]))`, concMatcher, rateWin), p),
		g.rangeQuery("receiver_depth", fmt.Sprintf(`sum by (queue) (dagflow_receiver_queue_depth%s)`, baseMatcher), p),

		g.instantQuery("top_queue_p95", fmt.Sprintf(`topk(10, histogram_quantile(0.95, sum by (task_name, subtask_name, le) (rate(dagflow_subtask_queue_duration_seconds_bucket%s[%s]))))`, matcher, win), p),
		g.instantQuery("top_exec_p95", fmt.Sprintf(`topk(10, histogram_quantile(0.95, sum by (task_name, subtask_name, le) (rate(dagflow_subtask_exec_duration_seconds_bucket%s[%s]))))`, matcher, win), p),
		g.instantQuery("top_busy", fmt.Sprintf(`topk(10, sum by (task_name, subtask_name) (increase(dagflow_subtask_busy_requeue_total%s[%s])))`, concMatcher, win), p),
	}

	raw, err := g.executeBatch(ctx, queries, p)
	if err != nil {
		return nil, err
	}

	resp := &SubtaskMetricsResponse{
		Configured: true,
		Provider:   g.Name(),
		FromMs:     p.From.UnixMilli(),
		ToMs:       p.To.UnixMilli(),
		QueueDuration: combineNamedSeries(
			extractSeries(raw["queue_p50"], "P50"),
			extractSeries(raw["queue_p95"], "P95"),
			extractSeries(raw["queue_p99"], "P99"),
		),
		ExecDuration: combineNamedSeries(
			extractSeries(raw["exec_p50"], "P50"),
			extractSeries(raw["exec_p95"], "P95"),
			extractSeries(raw["exec_p99"], "P99"),
		),
		Concurrency:   extractLabelledSeries(raw["concurrency"], "state"),
		BusyRequeue:   extractLabelledSeries(raw["busy_requeue"], "subtask_name"),
		ReceiverQueue: extractLabelledSeries(raw["receiver_depth"], "queue"),
		TopSubtasks:   buildSubtaskRanks(raw["top_queue_p95"], raw["top_exec_p95"], raw["top_busy"]),
	}

	var busyTotal float64
	for _, s := range resp.BusyRequeue {
		busyTotal += latestPointValue(s.Points)
	}
	resp.Summary = SubtaskSummary{
		RunningConcurrency: latestValueByName(resp.Concurrency, "running"),
		WaitingConcurrency: latestValueByName(resp.Concurrency, "waiting"),
		QueueP95Sec:        latestValueByName(resp.QueueDuration, "P95"),
		ExecP95Sec:         latestValueByName(resp.ExecDuration, "P95"),
		BusyRequeueRate:    busyTotal,
		ReceiverQueueDepth: latestValueByName(resp.ReceiverQueue, "subtask"),
	}

	g.setCache(cacheKey, resp)
	return resp, nil
}

func (g *GrafanaQueryProvider) QueryWorkers(ctx context.Context, p QueryParams) (*WorkerMetricsResponse, error) {
	if !g.Configured() {
		return &WorkerMetricsResponse{
			Configured: false,
			Provider:   g.Name(),
			Warning:    "Grafana data source is not configured; showing live NodeRegistry snapshot only",
		}, nil
	}

	cacheKey := g.buildCacheKey("workers", p)
	if cached, ok := g.getCache(cacheKey); ok {
		if resp, ok := cached.(*WorkerMetricsResponse); ok {
			return resp, nil
		}
	}

	callMatcher := g.buildMatcher(map[string]string{
		"node_id":   p.NodeID,
		"func_name": p.FuncName,
	})
	funcMatcher := g.buildMatcher(map[string]string{
		"func_name": p.FuncName,
	})
	rateWin := rateWindow(p.Step)

	queries := []grafanaQueryItem{
		g.rangeQuery("func_sat", fmt.Sprintf(`100 * sum by (func_name) (dagflow_worker_func_concurrency_active%s) / clamp_min(sum by (func_name) (dagflow_worker_func_concurrency_max%s), 1)`, callMatcher, callMatcher), p),
		g.rangeQuery("call_p50", fmt.Sprintf(`histogram_quantile(0.50, sum by (le) (rate(dagflow_remote_func_call_duration_seconds_bucket%s[%s])))`, callMatcher, rateWin), p),
		g.rangeQuery("call_p95", fmt.Sprintf(`histogram_quantile(0.95, sum by (le) (rate(dagflow_remote_func_call_duration_seconds_bucket%s[%s])))`, callMatcher, rateWin), p),
		g.rangeQuery("call_p99", fmt.Sprintf(`histogram_quantile(0.99, sum by (le) (rate(dagflow_remote_func_call_duration_seconds_bucket%s[%s])))`, callMatcher, rateWin), p),
		g.rangeQuery("call_rate", fmt.Sprintf(`sum by (status) (rate(dagflow_remote_func_call_duration_seconds_count%s[%s]))`, callMatcher, rateWin), p),
		g.rangeQuery("failover", fmt.Sprintf(`sum by (outcome) (rate(dagflow_remote_func_failover_total%s[%s]))`, funcMatcher, rateWin), p),
	}

	raw, err := g.executeBatch(ctx, queries, p)
	if err != nil {
		return nil, err
	}

	callRate := extractLabelledSeries(raw["call_rate"], "status")
	okRate := latestValueByName(callRate, "ok")
	errRate := latestValueByName(callRate, "error")
	busyRate := latestValueByName(callRate, "busy")
	totalRate := okRate + errRate + busyRate
	var errPct float64
	if totalRate > 0 {
		errPct = (errRate / totalRate) * 100
	}

	callDuration := combineNamedSeries(
		extractSeries(raw["call_p50"], "P50"),
		extractSeries(raw["call_p95"], "P95"),
		extractSeries(raw["call_p99"], "P99"),
	)

	resp := &WorkerMetricsResponse{
		Configured:     true,
		Provider:       g.Name(),
		FromMs:         p.From.UnixMilli(),
		ToMs:           p.To.UnixMilli(),
		FuncSaturation: extractLabelledSeries(raw["func_sat"], "func_name"),
		CallDuration:   callDuration,
		CallRate:       callRate,
		FailoverRate:   extractLabelledSeries(raw["failover"], "outcome"),
		Summary: WorkerSummary{
			CallP95Sec:    latestValueByName(callDuration, "P95"),
			CallErrorRate: errPct,
		},
	}

	g.setCache(cacheKey, resp)
	return resp, nil
}

func (g *GrafanaQueryProvider) executeBatch(ctx context.Context, queries []grafanaQueryItem, p QueryParams) (map[string]grafanaQueryResult, error) {
	reqPayload := grafanaDSQueryRequest{
		Queries: queries,
		From:    strconv.FormatInt(p.From.UnixMilli(), 10),
		To:      strconv.FormatInt(p.To.UnixMilli(), 10),
	}
	bodyBytes, err := json.Marshal(reqPayload)
	if err != nil {
		return nil, fmt.Errorf("marshal grafana query: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.baseURL+"/api/ds/query", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("create grafana request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if g.token != "" {
		req.Header.Set("Authorization", "Bearer "+g.token)
	}

	httpResp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request grafana /api/ds/query: %w", err)
	}
	defer httpResp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(httpResp.Body, 10<<20))
	if err != nil {
		return nil, fmt.Errorf("read grafana response: %w", err)
	}
	if httpResp.StatusCode >= 400 {
		msg := strings.TrimSpace(string(respBody))
		if len(msg) > 256 {
			msg = msg[:256] + "..."
		}
		return nil, fmt.Errorf("grafana /api/ds/query returned HTTP %d: %s", httpResp.StatusCode, msg)
	}

	var parsed grafanaDSQueryResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, fmt.Errorf("decode grafana response: %w", err)
	}
	return parsed.Results, nil
}

func (g *GrafanaQueryProvider) rangeQuery(refID, expr string, p QueryParams) grafanaQueryItem {
	stepMs := p.Step.Milliseconds()
	if stepMs <= 0 {
		stepMs = 15000
	}
	return grafanaQueryItem{
		RefID:         refID,
		Datasource:    grafanaDatasource{Type: "prometheus", UID: g.datasourceUID},
		Expr:          expr,
		Range:         true,
		IntervalMs:    stepMs,
		MaxDataPoints: 300,
	}
}

func (g *GrafanaQueryProvider) instantQuery(refID, expr string, p QueryParams) grafanaQueryItem {
	stepMs := p.Step.Milliseconds()
	if stepMs <= 0 {
		stepMs = 15000
	}
	return grafanaQueryItem{
		RefID:         refID,
		Datasource:    grafanaDatasource{Type: "prometheus", UID: g.datasourceUID},
		Expr:          expr,
		Range:         false,
		Instant:       true,
		IntervalMs:    stepMs,
		MaxDataPoints: 1,
	}
}

func (g *GrafanaQueryProvider) buildMatcher(filters map[string]string) string {
	merged := make(map[string]string, len(g.extraLabels)+len(filters))
	for k, v := range g.extraLabels {
		if k != "" && v != "" {
			merged[k] = v
		}
	}
	for k, v := range filters {
		if k != "" && v != "" {
			merged[k] = v
		}
	}
	if len(merged) == 0 {
		return ""
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		clean := sanitizeLabelName(k)
		if clean == "" {
			continue
		}
		parts = append(parts, fmt.Sprintf(`%s=%q`, clean, merged[k]))
	}
	if len(parts) == 0 {
		return ""
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func sanitizeLabelName(name string) string {
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		}
	}
	out := b.String()
	if out == "" {
		return ""
	}
	first := out[0]
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first == '_') {
		return ""
	}
	return out
}

func rateWindow(step time.Duration) string {
	win := step * 4
	if win < time.Minute {
		win = time.Minute
	}
	return fmt.Sprintf("%ds", int(win.Seconds()))
}

func rangeWindow(from, to time.Time) string {
	sec := int(to.Sub(from).Seconds())
	if sec < 60 {
		sec = 60
	}
	return fmt.Sprintf("%ds", sec)
}

func (g *GrafanaQueryProvider) buildCacheKey(tab string, p QueryParams) string {
	// Bucket timestamps to 5s to maximize cache hit ratio across concurrent viewers.
	fromBucket := p.From.Unix() / 5
	toBucket := p.To.Unix() / 5
	return fmt.Sprintf("%s|%d|%d|%d|%s|%s|%s|%s|%s",
		tab, fromBucket, toBucket, int(p.Step.Seconds()),
		p.FlowName, p.SubtaskName, p.Protocol, p.FuncName, p.NodeID)
}

func (g *GrafanaQueryProvider) getCache(key string) (any, bool) {
	g.cacheMu.RLock()
	entry, ok := g.cache[key]
	g.cacheMu.RUnlock()
	if !ok || time.Now().After(entry.expireAt) {
		return nil, false
	}
	return entry.value, true
}

const maxGrafanaCacheEntries = 512

func (g *GrafanaQueryProvider) setCache(key string, val any) {
	g.cacheMu.Lock()
	if len(g.cache) >= maxGrafanaCacheEntries {
		now := time.Now()
		for k, e := range g.cache {
			if now.After(e.expireAt) {
				delete(g.cache, k)
			}
		}
		// Hard cap eviction if still full under high-cardinality query burst.
		if len(g.cache) >= maxGrafanaCacheEntries {
			clear(g.cache)
		}
	}
	g.cache[key] = cacheEntry{expireAt: time.Now().Add(g.cacheTTL), value: val}
	g.cacheMu.Unlock()
}

func extractSeries(res grafanaQueryResult, fixedName string) []TimeSeries {
	return parseFrames(res, func(_ map[string]string, _ string) string {
		return fixedName
	})
}

func extractLabelledSeries(res grafanaQueryResult, labelKey string) []TimeSeries {
	return parseFrames(res, func(labels map[string]string, fallback string) string {
		if v := labels[labelKey]; v != "" {
			return v
		}
		if fallback != "" {
			return fallback
		}
		return "all"
	})
}

func parseFrames(res grafanaQueryResult, nameFn func(labels map[string]string, fallback string) string) []TimeSeries {
	var out []TimeSeries
	for _, frame := range res.Frames {
		if len(frame.Schema.Fields) < 2 || len(frame.Data.Values) < 2 {
			continue
		}
		timeIdx := -1
		for i, f := range frame.Schema.Fields {
			if f.Type == "time" || strings.EqualFold(f.Name, "time") {
				timeIdx = i
				break
			}
		}
		if timeIdx < 0 || timeIdx >= len(frame.Data.Values) {
			continue
		}
		times := frame.Data.Values[timeIdx]

		for i, f := range frame.Schema.Fields {
			if i == timeIdx || i >= len(frame.Data.Values) {
				continue
			}
			vals := frame.Data.Values[i]
			n := len(times)
			if len(vals) < n {
				n = len(vals)
			}
			pts := make([]TimeSeriesPoint, 0, n)
			for j := 0; j < n; j++ {
				ts, okT := toInt64(times[j])
				v, okV := toFloat64(vals[j])
				if !okT || !okV || math.IsNaN(v) || math.IsInf(v, 0) {
					continue
				}
				pts = append(pts, TimeSeriesPoint{Ts: ts, Value: v})
			}
			out = append(out, TimeSeries{
				Name:   nameFn(f.Labels, frame.Schema.Name),
				Labels: f.Labels,
				Points: pts,
			})
		}
	}
	return out
}

func buildSubtaskRanks(queueRes, execRes, busyRes grafanaQueryResult) []SubtaskRankItem {
	type key struct{ task, subtask string }
	items := make(map[key]*SubtaskRankItem)
	ensure := func(t, s string) *SubtaskRankItem {
		k := key{t, s}
		if it, ok := items[k]; ok {
			return it
		}
		it := &SubtaskRankItem{TaskName: t, SubtaskName: s}
		items[k] = it
		return it
	}

	for _, s := range parseFrames(queueRes, func(_ map[string]string, _ string) string { return "" }) {
		if s.Labels["subtask_name"] != "" {
			ensure(s.Labels["task_name"], s.Labels["subtask_name"]).QueueP95Sec = latestPointValue(s.Points)
		}
	}
	for _, s := range parseFrames(execRes, func(_ map[string]string, _ string) string { return "" }) {
		if s.Labels["subtask_name"] != "" {
			ensure(s.Labels["task_name"], s.Labels["subtask_name"]).ExecP95Sec = latestPointValue(s.Points)
		}
	}
	for _, s := range parseFrames(busyRes, func(_ map[string]string, _ string) string { return "" }) {
		if s.Labels["subtask_name"] != "" {
			ensure(s.Labels["task_name"], s.Labels["subtask_name"]).BusyCount = latestPointValue(s.Points)
		}
	}

	out := make([]SubtaskRankItem, 0, len(items))
	for _, it := range items {
		out = append(out, *it)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ExecP95Sec != out[j].ExecP95Sec {
			return out[i].ExecP95Sec > out[j].ExecP95Sec
		}
		return out[i].QueueP95Sec > out[j].QueueP95Sec
	})
	if len(out) > 10 {
		out = out[:10]
	}
	return out
}

func combineNamedSeries(groups ...[]TimeSeries) []TimeSeries {
	var out []TimeSeries
	for _, g := range groups {
		out = append(out, g...)
	}
	return out
}

func latestValueByName(series []TimeSeries, name string) float64 {
	for _, s := range series {
		if s.Name == name {
			return latestPointValue(s.Points)
		}
	}
	return 0
}

func latestPointValue(pts []TimeSeriesPoint) float64 {
	if len(pts) == 0 {
		return 0
	}
	return pts[len(pts)-1].Value
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case json.Number:
		i, err := x.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
