package monitor

import (
	"context"
	"sort"
	"time"

	"github.com/uptrace/bun"
)

// BuiltInQueryProvider serves Monitor Center queries directly from the 1-minute SQL rollup tables
// without requiring Prometheus or Grafana.
type BuiltInQueryProvider struct {
	db     *bun.DB
	tables BuiltinTableConfig
}

// NewBuiltInQueryProvider creates a SQL-backed non-TSDB QueryProvider with default table names.
func NewBuiltInQueryProvider(db *bun.DB) *BuiltInQueryProvider {
	return NewBuiltInQueryProviderWithTables(db, BuiltinTableConfig{})
}

// NewBuiltInQueryProviderWithTables creates a SQL-backed non-TSDB QueryProvider using custom physical table names.
func NewBuiltInQueryProviderWithTables(db *bun.DB, tables BuiltinTableConfig) *BuiltInQueryProvider {
	return &BuiltInQueryProvider{
		db:     db,
		tables: tables.Normalize(),
	}
}

func (b *BuiltInQueryProvider) Name() string     { return "builtin" }
func (b *BuiltInQueryProvider) Configured() bool { return b.db != nil }

func stepBucketSeconds(step time.Duration) int64 {
	sec := int64(step.Seconds())
	if sec < 60 {
		return 60
	}
	return ((sec + 59) / 60) * 60
}

func alignTs(ts, stepSec int64) int64 {
	return (ts / stepSec) * stepSec
}

func resolveStepSec(fromSec, toSec int64, step time.Duration) int64 {
	stepSec := stepBucketSeconds(step)
	start := alignTs(fromSec, stepSec)
	end := alignTs(toSec, stepSec)
	if end > start && int((end-start)/stepSec)+1 > 500 {
		raw := (end - start) / 499
		stepSec = ((raw + 59) / 60) * 60
		if stepSec < 60 {
			stepSec = 60
		}
	}
	return stepSec
}

func buildTimeGrid(fromSec, toSec, stepSec int64) []int64 {
	start := alignTs(fromSec, stepSec)
	end := alignTs(toSec, stepSec)
	if end < start {
		return []int64{start}
	}
	count := int((end-start)/stepSec) + 1
	out := make([]int64, 0, count)
	for ts := start; ts <= end; ts += stepSec {
		out = append(out, ts)
	}
	return out
}

func (b *BuiltInQueryProvider) QueryTasks(ctx context.Context, p QueryParams) (*TaskMetricsResponse, error) {
	if !b.Configured() {
		return &TaskMetricsResponse{
			Configured: false,
			Provider:   b.Name(),
			Warning:    "builtin monitor database is not initialized",
		}, nil
	}

	fromSec := (p.From.Unix() / 60) * 60
	toSec := (p.To.Unix() / 60) * 60
	stepSec := resolveStepSec(fromSec, toSec, p.Step)

	var rows []MonitorTaskBucket
	q := b.db.NewSelect().Model(&rows).ModelTableExpr(b.tables.TaskBucket).ColumnExpr("*").Where("bucket_ts >= ? AND bucket_ts <= ?", fromSec, toSec)
	if p.FlowName != "" {
		q = q.Where("task_name = ?", p.FlowName)
	}
	if err := q.Order("bucket_ts ASC").Scan(ctx); err != nil {
		return nil, err
	}

	type slot struct {
		succeeded, failed, cancelled int64
		running, overdue, scheduled  float64
		queueBuckets                 []int64
		execBuckets                  []int64
	}
	slots := make(map[int64]*slot)
	getSlot := func(ts int64) *slot {
		s, ok := slots[ts]
		if !ok {
			s = &slot{
				queueBuckets: make([]int64, len(builtinQueueBounds)+1),
				execBuckets:  make([]int64, len(builtinExecBounds)+1),
			}
			slots[ts] = s
		}
		return s
	}

	type minConc struct {
		running, overdue, scheduled float64
	}
	perMinConc := make(map[int64]*minConc)
	var totalSucceeded, totalFailed, totalCancelled int64
	winQueueBuckets := make([]int64, len(builtinQueueBounds)+1)
	winExecBuckets := make([]int64, len(builtinExecBounds)+1)
	for i := range rows {
		r := &rows[i]
		ts := alignTs(r.BucketTs, stepSec)
		s := getSlot(ts)
		s.succeeded += r.SucceededCount
		s.failed += r.FailedCount
		s.cancelled += r.CancelledCount
		mc, ok := perMinConc[r.BucketTs]
		if !ok {
			mc = &minConc{}
			perMinConc[r.BucketTs] = mc
		}
		mc.running += r.RunningMax
		mc.overdue += r.PendingOverdueMax
		mc.scheduled += r.PendingScheduledMax
		qb := decodeBuckets(r.QueueBuckets, len(builtinQueueBounds)+1)
		eb := decodeBuckets(r.ExecBuckets, len(builtinExecBounds)+1)
		mergeBuckets(s.queueBuckets, qb)
		mergeBuckets(s.execBuckets, eb)
		mergeBuckets(winQueueBuckets, qb)
		mergeBuckets(winExecBuckets, eb)

		totalSucceeded += r.SucceededCount
		totalFailed += r.FailedCount
		totalCancelled += r.CancelledCount
	}
	for minTs, mc := range perMinConc {
		s := getSlot(alignTs(minTs, stepSec))
		if mc.running > s.running {
			s.running = mc.running
		}
		if mc.overdue > s.overdue {
			s.overdue = mc.overdue
		}
		if mc.scheduled > s.scheduled {
			s.scheduled = mc.scheduled
		}
	}

	timestamps := buildTimeGrid(fromSec, toSec, stepSec)
	qP50, qP95, qP99 := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	eP50, eP95, eP99 := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	cRun, cOver, cSched := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	tSucc, tFail, tCanc := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))

	stepFloat := float64(stepSec)
	var latestActiveRun, latestActiveOver, latestActiveSched float64
	for _, ts := range timestamps {
		tsMs := ts * 1000
		s := slots[ts]
		if s == nil {
			latestActiveRun = 0
			latestActiveOver = 0
			latestActiveSched = 0
			qP50 = append(qP50, TimeSeriesPoint{Ts: tsMs, Value: 0})
			qP95 = append(qP95, TimeSeriesPoint{Ts: tsMs, Value: 0})
			qP99 = append(qP99, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP50 = append(eP50, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP95 = append(eP95, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP99 = append(eP99, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cRun = append(cRun, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cOver = append(cOver, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cSched = append(cSched, TimeSeriesPoint{Ts: tsMs, Value: 0})
			tSucc = append(tSucc, TimeSeriesPoint{Ts: tsMs, Value: 0})
			tFail = append(tFail, TimeSeriesPoint{Ts: tsMs, Value: 0})
			tCanc = append(tCanc, TimeSeriesPoint{Ts: tsMs, Value: 0})
			continue
		}
		latestActiveRun = s.running
		latestActiveOver = s.overdue
		latestActiveSched = s.scheduled
		qP50 = append(qP50, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.50)})
		qP95 = append(qP95, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.95)})
		qP99 = append(qP99, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.99)})

		eP50 = append(eP50, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.50)})
		eP95 = append(eP95, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.95)})
		eP99 = append(eP99, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.99)})

		cRun = append(cRun, TimeSeriesPoint{Ts: tsMs, Value: s.running})
		cOver = append(cOver, TimeSeriesPoint{Ts: tsMs, Value: s.overdue})
		cSched = append(cSched, TimeSeriesPoint{Ts: tsMs, Value: s.scheduled})

		tSucc = append(tSucc, TimeSeriesPoint{Ts: tsMs, Value: float64(s.succeeded) / stepFloat})
		tFail = append(tFail, TimeSeriesPoint{Ts: tsMs, Value: float64(s.failed) / stepFloat})
		tCanc = append(tCanc, TimeSeriesPoint{Ts: tsMs, Value: float64(s.cancelled) / stepFloat})
	}

	totalCompleted := float64(totalSucceeded + totalFailed + totalCancelled)
	var successRate float64
	if totalCompleted > 0 {
		successRate = (float64(totalSucceeded) / totalCompleted) * 100
	}

	return &TaskMetricsResponse{
		Configured: true,
		Provider:   b.Name(),
		FromMs:     p.From.UnixMilli(),
		ToMs:       p.To.UnixMilli(),
		Summary: TaskSummary{
			ActiveConcurrency: latestActiveRun,
			PendingOverdue:    latestActiveOver,
			PendingScheduled:  latestActiveSched,
			QueueP95Sec:       histogramQuantile(winQueueBuckets, builtinQueueBounds, 0.95),
			ExecP95Sec:        histogramQuantile(winExecBuckets, builtinExecBounds, 0.95),
			TotalCompleted:    totalCompleted,
			SuccessRate:       successRate,
		},
		QueueDuration: []TimeSeries{
			{Name: "P50", Points: qP50},
			{Name: "P95", Points: qP95},
			{Name: "P99", Points: qP99},
		},
		ExecDuration: []TimeSeries{
			{Name: "P50", Points: eP50},
			{Name: "P95", Points: eP95},
			{Name: "P99", Points: eP99},
		},
		Concurrency: []TimeSeries{
			{Name: "running", Points: cRun},
			{Name: "pending_overdue", Points: cOver},
			{Name: "pending_scheduled", Points: cSched},
		},
		Throughput: []TimeSeries{
			{Name: "succeeded", Points: tSucc},
			{Name: "failed", Points: tFail},
			{Name: "cancelled", Points: tCanc},
		},
	}, nil
}

func (b *BuiltInQueryProvider) QuerySubtasks(ctx context.Context, p QueryParams) (*SubtaskMetricsResponse, error) {
	if !b.Configured() {
		return &SubtaskMetricsResponse{
			Configured: false,
			Provider:   b.Name(),
			Warning:    "builtin monitor database is not initialized",
		}, nil
	}

	fromSec := (p.From.Unix() / 60) * 60
	toSec := (p.To.Unix() / 60) * 60
	stepSec := resolveStepSec(fromSec, toSec, p.Step)

	var rows []MonitorSubtaskBucket
	q := b.db.NewSelect().Model(&rows).ModelTableExpr(b.tables.SubtaskBucket).ColumnExpr("*").Where("bucket_ts >= ? AND bucket_ts <= ?", fromSec, toSec)
	if err := q.Order("bucket_ts ASC").Scan(ctx); err != nil {
		return nil, err
	}

	type slot struct {
		running, waiting float64
		receiverDepth    float64
		queueBuckets     []int64
		execBuckets      []int64
		busyBySubtask    map[string]int64
	}
	slots := make(map[int64]*slot)
	getSlot := func(ts int64) *slot {
		s, ok := slots[ts]
		if !ok {
			s = &slot{
				queueBuckets:  make([]int64, len(builtinQueueBounds)+1),
				execBuckets:   make([]int64, len(builtinExecBounds)+1),
				busyBySubtask: make(map[string]int64),
			}
			slots[ts] = s
		}
		return s
	}

	type rankKey struct{ task, subtask string }
	type rankAgg struct {
		queueBuckets []int64
		execBuckets  []int64
		busyCount    int64
	}
	ranks := make(map[rankKey]*rankAgg)
	getRank := func(t, st string) *rankAgg {
		k := rankKey{t, st}
		a, ok := ranks[k]
		if !ok {
			a = &rankAgg{
				queueBuckets: make([]int64, len(builtinQueueBounds)+1),
				execBuckets:  make([]int64, len(builtinExecBounds)+1),
			}
			ranks[k] = a
		}
		return a
	}

	type subMinConc struct {
		running, waiting float64
	}
	perMinSubConc := make(map[int64]*subMinConc)
	busyNames := make(map[string]struct{})
	winQueueBuckets := make([]int64, len(builtinQueueBounds)+1)
	winExecBuckets := make([]int64, len(builtinExecBounds)+1)
	for i := range rows {
		r := &rows[i]
		ts := alignTs(r.BucketTs, stepSec)
		if r.TaskName == "_engine" && r.SubtaskName == "_receiver" {
			s := getSlot(ts)
			if r.ReceiverDepthMax > s.receiverDepth {
				s.receiverDepth = r.ReceiverDepthMax
			}
			continue
		}
		if p.FlowName != "" && r.TaskName != p.FlowName {
			continue
		}
		if p.SubtaskName != "" && r.SubtaskName != p.SubtaskName {
			continue
		}
		if p.Protocol != "" && r.Protocol != "_all" && r.Protocol != p.Protocol {
			continue
		}

		s := getSlot(ts)
		mc, ok := perMinSubConc[r.BucketTs]
		if !ok {
			mc = &subMinConc{}
			perMinSubConc[r.BucketTs] = mc
		}
		mc.running += r.RunningMax
		mc.waiting += r.WaitingMax
		if r.BusyRequeueCount > 0 {
			s.busyBySubtask[r.SubtaskName] += r.BusyRequeueCount
			busyNames[r.SubtaskName] = struct{}{}
		}
		qb := decodeBuckets(r.QueueBuckets, len(builtinQueueBounds)+1)
		eb := decodeBuckets(r.ExecBuckets, len(builtinExecBounds)+1)
		mergeBuckets(s.queueBuckets, qb)
		mergeBuckets(s.execBuckets, eb)
		mergeBuckets(winQueueBuckets, qb)
		mergeBuckets(winExecBuckets, eb)

		rk := getRank(r.TaskName, r.SubtaskName)
		mergeBuckets(rk.queueBuckets, qb)
		mergeBuckets(rk.execBuckets, eb)
		rk.busyCount += r.BusyRequeueCount
	}
	for minTs, mc := range perMinSubConc {
		s := getSlot(alignTs(minTs, stepSec))
		if mc.running > s.running {
			s.running = mc.running
		}
		if mc.waiting > s.waiting {
			s.waiting = mc.waiting
		}
	}

	timestamps := buildTimeGrid(fromSec, toSec, stepSec)
	qP50, qP95, qP99 := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	eP50, eP95, eP99 := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	cRun, cWait, rDepth := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))

	busySeriesMap := make(map[string][]TimeSeriesPoint, len(busyNames))
	stepFloat := float64(stepSec)
	var latestRun, latestWait, latestDepth float64
	for _, ts := range timestamps {
		tsMs := ts * 1000
		s := slots[ts]
		if s == nil {
			latestRun = 0
			latestWait = 0
			latestDepth = 0
			qP50 = append(qP50, TimeSeriesPoint{Ts: tsMs, Value: 0})
			qP95 = append(qP95, TimeSeriesPoint{Ts: tsMs, Value: 0})
			qP99 = append(qP99, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP50 = append(eP50, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP95 = append(eP95, TimeSeriesPoint{Ts: tsMs, Value: 0})
			eP99 = append(eP99, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cRun = append(cRun, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cWait = append(cWait, TimeSeriesPoint{Ts: tsMs, Value: 0})
			rDepth = append(rDepth, TimeSeriesPoint{Ts: tsMs, Value: 0})
			for name := range busyNames {
				busySeriesMap[name] = append(busySeriesMap[name], TimeSeriesPoint{Ts: tsMs, Value: 0})
			}
			continue
		}
		latestRun = s.running
		latestWait = s.waiting
		latestDepth = s.receiverDepth
		qP50 = append(qP50, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.50)})
		qP95 = append(qP95, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.95)})
		qP99 = append(qP99, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.queueBuckets, builtinQueueBounds, 0.99)})

		eP50 = append(eP50, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.50)})
		eP95 = append(eP95, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.95)})
		eP99 = append(eP99, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.execBuckets, builtinExecBounds, 0.99)})

		cRun = append(cRun, TimeSeriesPoint{Ts: tsMs, Value: s.running})
		cWait = append(cWait, TimeSeriesPoint{Ts: tsMs, Value: s.waiting})
		rDepth = append(rDepth, TimeSeriesPoint{Ts: tsMs, Value: s.receiverDepth})

		for name := range busyNames {
			busySeriesMap[name] = append(busySeriesMap[name], TimeSeriesPoint{
				Ts:    tsMs,
				Value: float64(s.busyBySubtask[name]) / stepFloat,
			})
		}
	}

	busySeries := make([]TimeSeries, 0, len(busySeriesMap))
	var busyRateSum float64
	for name, pts := range busySeriesMap {
		busySeries = append(busySeries, TimeSeries{Name: name, Points: pts})
		busyRateSum += latestPointValue(pts)
	}
	sort.Slice(busySeries, func(i, j int) bool { return busySeries[i].Name < busySeries[j].Name })

	topSubtasks := make([]SubtaskRankItem, 0, len(ranks))
	for k, agg := range ranks {
		topSubtasks = append(topSubtasks, SubtaskRankItem{
			TaskName:    k.task,
			SubtaskName: k.subtask,
			QueueP95Sec: histogramQuantile(agg.queueBuckets, builtinQueueBounds, 0.95),
			ExecP95Sec:  histogramQuantile(agg.execBuckets, builtinExecBounds, 0.95),
			BusyCount:   float64(agg.busyCount),
		})
	}
	sort.Slice(topSubtasks, func(i, j int) bool {
		if topSubtasks[i].ExecP95Sec != topSubtasks[j].ExecP95Sec {
			return topSubtasks[i].ExecP95Sec > topSubtasks[j].ExecP95Sec
		}
		return topSubtasks[i].QueueP95Sec > topSubtasks[j].QueueP95Sec
	})
	if len(topSubtasks) > 10 {
		topSubtasks = topSubtasks[:10]
	}

	return &SubtaskMetricsResponse{
		Configured: true,
		Provider:   b.Name(),
		FromMs:     p.From.UnixMilli(),
		ToMs:       p.To.UnixMilli(),
		Summary: SubtaskSummary{
			RunningConcurrency: latestRun,
			WaitingConcurrency: latestWait,
			QueueP95Sec:        histogramQuantile(winQueueBuckets, builtinQueueBounds, 0.95),
			ExecP95Sec:         histogramQuantile(winExecBuckets, builtinExecBounds, 0.95),
			BusyRequeueRate:    busyRateSum,
			ReceiverQueueDepth: latestDepth,
		},
		QueueDuration: []TimeSeries{
			{Name: "P50", Points: qP50},
			{Name: "P95", Points: qP95},
			{Name: "P99", Points: qP99},
		},
		ExecDuration: []TimeSeries{
			{Name: "P50", Points: eP50},
			{Name: "P95", Points: eP95},
			{Name: "P99", Points: eP99},
		},
		Concurrency: []TimeSeries{
			{Name: "running", Points: cRun},
			{Name: "waiting", Points: cWait},
		},
		BusyRequeue: busySeries,
		ReceiverQueue: []TimeSeries{
			{Name: "subtask", Points: rDepth},
		},
		TopSubtasks: topSubtasks,
	}, nil
}

func (b *BuiltInQueryProvider) QueryWorkers(ctx context.Context, p QueryParams) (*WorkerMetricsResponse, error) {
	if !b.Configured() {
		return &WorkerMetricsResponse{
			Configured: false,
			Provider:   b.Name(),
			Warning:    "builtin monitor database is not initialized",
		}, nil
	}

	fromSec := (p.From.Unix() / 60) * 60
	toSec := (p.To.Unix() / 60) * 60
	stepSec := resolveStepSec(fromSec, toSec, p.Step)

	var rows []MonitorWorkerBucket
	q := b.db.NewSelect().Model(&rows).ModelTableExpr(b.tables.WorkerBucket).ColumnExpr("*").Where("bucket_ts >= ? AND bucket_ts <= ?", fromSec, toSec)
	if p.FuncName != "" {
		q = q.Where("func_name = ?", p.FuncName)
	}
	if err := q.Order("bucket_ts ASC").Scan(ctx); err != nil {
		return nil, err
	}

	type funcLoad struct {
		active float64
		max    float64
	}
	type slot struct {
		okCount, busyCount, errCount    int64
		foBusyRetry, foOk, foExhausted  int64
		callBuckets                     []int64
		funcLoads                       map[string]*funcLoad
	}
	slots := make(map[int64]*slot)
	getSlot := func(ts int64) *slot {
		s, ok := slots[ts]
		if !ok {
			s = &slot{
				callBuckets: make([]int64, len(builtinExecBounds)+1),
				funcLoads:   make(map[string]*funcLoad),
			}
			slots[ts] = s
		}
		return s
	}

	funcNames := make(map[string]struct{})
	winCallBuckets := make([]int64, len(builtinExecBounds)+1)
	var winOk, winBusy, winErr int64
	for i := range rows {
		r := &rows[i]
		if p.NodeID != "" && r.NodeID != "_cluster" && r.NodeID != p.NodeID {
			continue
		}
		ts := alignTs(r.BucketTs, stepSec)
		s := getSlot(ts)
		s.okCount += r.CallOkCount
		s.busyCount += r.CallBusyCount
		s.errCount += r.CallErrorCount
		s.foBusyRetry += r.FailoverBusyRetry
		s.foOk += r.FailoverOk
		s.foExhausted += r.FailoverExhausted
		cb := decodeBuckets(r.CallBuckets, len(builtinExecBounds)+1)
		mergeBuckets(s.callBuckets, cb)
		mergeBuckets(winCallBuckets, cb)
		winOk += r.CallOkCount
		winBusy += r.CallBusyCount
		winErr += r.CallErrorCount

		if r.NodeID != "_cluster" && r.FuncName != "_all" && (r.ActiveMax > 0 || r.MaxConc > 0) {
			fl, ok := s.funcLoads[r.FuncName]
			if !ok {
				fl = &funcLoad{}
				s.funcLoads[r.FuncName] = fl
			}
			fl.active += r.ActiveMax
			fl.max += r.MaxConc
			funcNames[r.FuncName] = struct{}{}
		}
	}

	timestamps := buildTimeGrid(fromSec, toSec, stepSec)
	cP50, cP95, cP99 := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	rOk, rBusy, rErr := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	fRetry, fOk, fExh := make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps)), make([]TimeSeriesPoint, 0, len(timestamps))
	satMap := make(map[string][]TimeSeriesPoint, len(funcNames))

	stepFloat := float64(stepSec)
	for _, ts := range timestamps {
		tsMs := ts * 1000
		s := slots[ts]
		if s == nil {
			cP50 = append(cP50, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cP95 = append(cP95, TimeSeriesPoint{Ts: tsMs, Value: 0})
			cP99 = append(cP99, TimeSeriesPoint{Ts: tsMs, Value: 0})
			rOk = append(rOk, TimeSeriesPoint{Ts: tsMs, Value: 0})
			rBusy = append(rBusy, TimeSeriesPoint{Ts: tsMs, Value: 0})
			rErr = append(rErr, TimeSeriesPoint{Ts: tsMs, Value: 0})
			fRetry = append(fRetry, TimeSeriesPoint{Ts: tsMs, Value: 0})
			fOk = append(fOk, TimeSeriesPoint{Ts: tsMs, Value: 0})
			fExh = append(fExh, TimeSeriesPoint{Ts: tsMs, Value: 0})
			for fn := range funcNames {
				satMap[fn] = append(satMap[fn], TimeSeriesPoint{Ts: tsMs, Value: 0})
			}
			continue
		}
		cP50 = append(cP50, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.callBuckets, builtinExecBounds, 0.50)})
		cP95 = append(cP95, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.callBuckets, builtinExecBounds, 0.95)})
		cP99 = append(cP99, TimeSeriesPoint{Ts: tsMs, Value: histogramQuantile(s.callBuckets, builtinExecBounds, 0.99)})

		rOk = append(rOk, TimeSeriesPoint{Ts: tsMs, Value: float64(s.okCount) / stepFloat})
		rBusy = append(rBusy, TimeSeriesPoint{Ts: tsMs, Value: float64(s.busyCount) / stepFloat})
		rErr = append(rErr, TimeSeriesPoint{Ts: tsMs, Value: float64(s.errCount) / stepFloat})

		fRetry = append(fRetry, TimeSeriesPoint{Ts: tsMs, Value: float64(s.foBusyRetry) / stepFloat})
		fOk = append(fOk, TimeSeriesPoint{Ts: tsMs, Value: float64(s.foOk) / stepFloat})
		fExh = append(fExh, TimeSeriesPoint{Ts: tsMs, Value: float64(s.foExhausted) / stepFloat})

		for fn := range funcNames {
			var pct float64
			if fl := s.funcLoads[fn]; fl != nil && fl.max > 0 {
				pct = (fl.active / fl.max) * 100
			}
			satMap[fn] = append(satMap[fn], TimeSeriesPoint{Ts: tsMs, Value: pct})
		}
	}

	funcSat := make([]TimeSeries, 0, len(satMap))
	for fn, pts := range satMap {
		funcSat = append(funcSat, TimeSeries{Name: fn, Points: pts})
	}
	sort.Slice(funcSat, func(i, j int) bool { return funcSat[i].Name < funcSat[j].Name })

	var errRate float64
	if total := winOk + winBusy + winErr; total > 0 {
		errRate = (float64(winErr) / float64(total)) * 100
	}

	return &WorkerMetricsResponse{
		Configured:     true,
		Provider:       b.Name(),
		FromMs:         p.From.UnixMilli(),
		ToMs:           p.To.UnixMilli(),
		FuncSaturation: funcSat,
		CallDuration: []TimeSeries{
			{Name: "P50", Points: cP50},
			{Name: "P95", Points: cP95},
			{Name: "P99", Points: cP99},
		},
		CallRate: []TimeSeries{
			{Name: "ok", Points: rOk},
			{Name: "busy", Points: rBusy},
			{Name: "error", Points: rErr},
		},
		FailoverRate: []TimeSeries{
			{Name: "busy_retry", Points: fRetry},
			{Name: "failover_ok", Points: fOk},
			{Name: "exhausted", Points: fExh},
		},
		Summary: WorkerSummary{
			CallP95Sec:    histogramQuantile(winCallBuckets, builtinExecBounds, 0.95),
			CallErrorRate: errRate,
		},
	}, nil
}
