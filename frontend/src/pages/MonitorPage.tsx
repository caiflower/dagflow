import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import axios from 'axios';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Cpu,
  Gauge,
  Layers,
  ListChecks,
  RefreshCw,
  Server,
  Zap,
} from 'lucide-react';
import {
  monitorApi,
  type MonitorConfigResponse,
  type SubtaskMetricsResponse,
  type TaskMetricsResponse,
  type WorkerMetricsResponse,
} from '../api/monitor';
import EChartCard from '../components/monitor/EChartCard';
import PageHeader from '../components/layout/PageHeader';
import Badge from '../components/ui/Badge';
import Button from '../components/ui/Button';
import { translate, useI18n, useI18nStore } from '../i18n';

type DimensionTab = 'tasks' | 'subtasks' | 'workers';

const TIME_RANGES = [
  { value: '15m', label: '15m' },
  { value: '1h', label: '1h' },
  { value: '6h', label: '6h' },
  { value: '24h', label: '24h' },
  { value: '7d', label: '7d' },
];

function fmtDuration(sec: number): string {
  if (!Number.isFinite(sec) || sec <= 0) return '0s';
  if (sec < 1) return `${(sec * 1000).toFixed(0)}ms`;
  if (sec < 60) return `${sec.toFixed(2)}s`;
  return `${(sec / 60).toFixed(1)}m`;
}

function fmtHeartbeat(
  ts: number,
  t: (key: 'common.justNow' | 'common.secondsAgo' | 'common.minutesAgo' | 'common.hoursAgo', params?: Record<string, string | number>) => string,
): string {
  if (!ts) return '-';
  const diff = Math.max(0, Math.floor((Date.now() - ts * 1000) / 1000));
  if (diff < 5) return t('common.justNow');
  if (diff < 60) return t('common.secondsAgo', { n: diff });
  if (diff < 3600) return t('common.minutesAgo', { n: Math.floor(diff / 60) });
  return t('common.hoursAgo', { n: Math.floor(diff / 3600) });
}

function extractSparkline(series?: { points?: { value: number }[] }[], index = 0): number[] | undefined {
  const pts = series?.[index]?.points;
  if (!pts || pts.length < 2) return undefined;
  return pts.slice(-24).map((p) => p.value);
}

function MiniSparkline({ values, color }: { values: number[]; color: string }) {
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const w = 72;
  const h = 24;
  const pad = 2;
  const points = values
    .map((v, i) => {
      const x = pad + (i / (values.length - 1)) * (w - pad * 2);
      const y = h - pad - ((v - min) / span) * (h - pad * 2);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(' ');

  return (
    <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} className="flex-shrink-0 overflow-visible" aria-hidden="true">
      <polyline
        fill="none"
        stroke={color}
        strokeWidth="1.6"
        strokeLinecap="round"
        strokeLinejoin="round"
        points={points}
      />
    </svg>
  );
}

function KpiCard({
  label,
  value,
  sub,
  icon: Icon,
  tone = 'default',
  trend,
}: {
  label: string;
  value: string;
  sub?: string;
  icon: React.ComponentType<{ size?: number }>;
  tone?: 'default' | 'good' | 'warn' | 'danger';
  trend?: number[];
}) {
  const toneColor: Record<string, string> = {
    default: 'var(--text-primary)',
    good: 'var(--success)',
    warn: 'var(--warning)',
    danger: 'var(--danger)',
  };
  const iconBg: Record<string, string> = {
    default: 'var(--accent-subtle)',
    good: 'var(--success-subtle)',
    warn: 'var(--warning-subtle)',
    danger: 'var(--danger-subtle)',
  };
  const iconFg: Record<string, string> = {
    default: 'var(--accent-primary)',
    good: 'var(--success)',
    warn: 'var(--warning)',
    danger: 'var(--danger)',
  };

  return (
    <div className="surface-card px-5 py-4 flex flex-col justify-between">
      <div className="flex items-center justify-between gap-2">
        <span className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
          {label}
        </span>
        <span
          className="w-7 h-7 rounded-lg flex items-center justify-center flex-shrink-0"
          style={{ background: iconBg[tone], color: iconFg[tone] }}
        >
          <Icon size={14} />
        </span>
      </div>
      <div className="flex items-end justify-between gap-3 mt-3">
        <div
          className="text-[28px] font-bold tracking-tight leading-none tabular-nums"
          style={{ color: toneColor[tone] }}
        >
          {value}
        </div>
        {trend && trend.length >= 2 && (
          <MiniSparkline values={trend} color={iconFg[tone]} />
        )}
      </div>
      {sub && (
        <div className="text-xs mt-2 truncate" style={{ color: 'var(--text-muted)' }}>
          {sub}
        </div>
      )}
    </div>
  );
}

export default function MonitorPage() {
  const { t } = useI18n();
  const [tab, setTab] = useState<DimensionTab>('tasks');
  const [range, setRange] = useState('1h');
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [loading, setLoading] = useState(false);

  const [config, setConfig] = useState<MonitorConfigResponse | null>(null);
  const [flowFilter, setFlowFilter] = useState('');
  const [subtaskFilter, setSubtaskFilter] = useState('');
  const [protocolFilter, setProtocolFilter] = useState('');
  const [funcFilter, setFuncFilter] = useState('');
  const [nodeFilter, setNodeFilter] = useState('');

  const [taskData, setTaskData] = useState<TaskMetricsResponse | null>(null);
  const [subtaskData, setSubtaskData] = useState<SubtaskMetricsResponse | null>(null);
  const [workerData, setWorkerData] = useState<WorkerMetricsResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    monitorApi
      .getConfig()
      .then((cfg) => setConfig(cfg))
      .catch(() => {});
  }, []);

  const fetchMetrics = useCallback(async () => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    setLoading(true);
    setError(null);
    try {
      if (tab === 'tasks') {
        const res = await monitorApi.getTasks({ range, flow: flowFilter || undefined }, controller.signal);
        setTaskData(res);
      } else if (tab === 'subtasks') {
        const res = await monitorApi.getSubtasks({
          range,
          flow: flowFilter || undefined,
          subtask: subtaskFilter || undefined,
          protocol: protocolFilter || undefined,
        }, controller.signal);
        setSubtaskData(res);
      } else {
        const res = await monitorApi.getWorkers({
          range,
          func: funcFilter || undefined,
          node: nodeFilter || undefined,
        }, controller.signal);
        setWorkerData(res);
      }
    } catch (err: unknown) {
      if (axios.isCancel(err)) return;
      setError(err instanceof Error ? err.message : translate(useI18nStore.getState().locale, 'monitor.loadFailed'));
    } finally {
      if (abortRef.current === controller) {
        setLoading(false);
      }
    }
  }, [tab, range, flowFilter, subtaskFilter, protocolFilter, funcFilter, nodeFilter]);

  useEffect(() => {
    fetchMetrics();
    return () => {
      abortRef.current?.abort();
    };
  }, [fetchMetrics]);

  useEffect(() => {
    if (autoRefresh) {
      timerRef.current = setInterval(fetchMetrics, 15000);
    }
    return () => {
      if (timerRef.current) clearInterval(timerRef.current);
    };
  }, [autoRefresh, fetchMetrics]);

  const taskTimeRange = useMemo<[number, number] | undefined>(
    () => (taskData?.fromMs && taskData?.toMs ? [taskData.fromMs, taskData.toMs] : undefined),
    [taskData?.fromMs, taskData?.toMs],
  );
  const subtaskTimeRange = useMemo<[number, number] | undefined>(
    () => (subtaskData?.fromMs && subtaskData?.toMs ? [subtaskData.fromMs, subtaskData.toMs] : undefined),
    [subtaskData?.fromMs, subtaskData?.toMs],
  );
  const workerTimeRange = useMemo<[number, number] | undefined>(
    () => (workerData?.fromMs && workerData?.toMs ? [workerData.fromMs, workerData.toMs] : undefined),
    [workerData?.fromMs, workerData?.toMs],
  );

  const activeWarning =
    (tab === 'tasks' ? taskData?.warning : tab === 'subtasks' ? subtaskData?.warning : workerData?.warning) ||
    (!config?.configured ? config?.message : undefined);

  const filterInputStyle = {
    background: 'var(--bg-sidebar)',
    color: 'var(--text-primary)',
    border: '1px solid var(--border-subtle)',
  };

  return (
    <div className="max-w-[1440px] mx-auto px-8 py-7 space-y-5">
      {/* Tier 1: Page Header & Global Time Controls */}
      <PageHeader
        title={t('monitor.title')}
        badge={
          config && (
            <Badge variant={config.configured ? 'success' : 'warning'} dot>
              {config.provider.toUpperCase()} {config.configured ? t('monitor.connected') : t('monitor.notConfigured')}
            </Badge>
          )
        }
        description={t('monitor.description')}
        actions={
          <>
            {/* Segmented Time Range Control */}
            <div
              className="inline-flex items-center rounded-lg p-0.5 gap-0.5"
              style={{
                background: 'var(--bg-tertiary)',
                border: '1px solid var(--border-subtle)',
              }}
            >
              {TIME_RANGES.map((r) => {
                const active = range === r.value;
                return (
                  <button
                    key={r.value}
                    onClick={() => setRange(r.value)}
                    className="h-7 px-2.5 text-xs font-mono rounded-md transition-all cursor-pointer"
                    style={{
                      background: active ? 'var(--bg-primary)' : 'transparent',
                      color: active ? 'var(--text-primary)' : 'var(--text-muted)',
                      fontWeight: active ? 600 : 500,
                      boxShadow: active ? 'var(--shadow-sm)' : 'none',
                    }}
                  >
                    {r.label}
                  </button>
                );
              })}
            </div>

            <div className="h-4 w-px mx-0.5" style={{ background: 'var(--border-subtle)' }} />

            <button
              onClick={() => setAutoRefresh((v) => !v)}
              className="inline-flex items-center gap-1.5 h-8 px-2.5 rounded-lg text-xs font-medium transition-colors cursor-pointer"
              style={{
                background: autoRefresh ? 'var(--success-subtle)' : 'transparent',
                color: autoRefresh ? 'var(--success)' : 'var(--text-muted)',
              }}
              title={t('monitor.liveRefreshTitle')}
            >
              <span
                className="w-1.5 h-1.5 rounded-full"
                style={{ background: autoRefresh ? 'var(--success)' : 'var(--text-muted)' }}
              />
              {t('monitor.liveRefresh')}
            </button>

            <Button variant="secondary" size="sm" onClick={fetchMetrics} disabled={loading}>
              <RefreshCw size={13} className={loading ? 'animate-spin' : ''} />
              {t('common.refresh')}
            </Button>
          </>
        }
      />

      {/* Tier 2: Underline Dimension Tabs + Inline Context Filters */}
      <div
        className="flex flex-wrap items-center justify-between gap-3"
        style={{ borderBottom: '1px solid var(--border-subtle)' }}
      >
        <div className="inline-flex items-center gap-6">
          {[
            { id: 'tasks' as DimensionTab, label: t('monitor.tab.tasks'), icon: ListChecks },
            { id: 'subtasks' as DimensionTab, label: t('monitor.tab.subtasks'), icon: Layers },
            { id: 'workers' as DimensionTab, label: t('monitor.tab.workers'), icon: Cpu },
          ].map(({ id, label, icon: Icon }) => {
            const active = tab === id;
            return (
              <button
                key={id}
                onClick={() => setTab(id)}
                className="inline-flex items-center gap-2 pb-3 pt-1 text-[13px] transition-colors cursor-pointer relative -mb-px"
                style={{
                  color: active ? 'var(--text-primary)' : 'var(--text-muted)',
                  fontWeight: active ? 600 : 500,
                  borderBottom: `2px solid ${active ? 'var(--accent-primary)' : 'transparent'}`,
                }}
              >
                <Icon size={14} style={{ color: active ? 'var(--accent-primary)' : 'var(--text-muted)' }} />
                {label}
              </button>
            );
          })}
        </div>

        {/* Context-sensitive Filters */}
        <div className="flex flex-wrap items-center gap-2 pb-2">
          {(tab === 'tasks' || tab === 'subtasks') && (
            <select
              value={flowFilter}
              onChange={(e) => setFlowFilter(e.target.value)}
              className="h-8 text-xs rounded-lg px-2.5 outline-none cursor-pointer"
              style={filterInputStyle}
            >
              <option value="">{t('monitor.filter.allFlows')}</option>
              {(config?.flows || []).map((f) => (
                <option key={f} value={f}>
                  {f}
                </option>
              ))}
            </select>
          )}

          {tab === 'subtasks' && (
            <>
              <input
                type="text"
                placeholder={t('monitor.filter.subtaskPlaceholder')}
                value={subtaskFilter}
                onChange={(e) => setSubtaskFilter(e.target.value)}
                className="h-8 text-xs rounded-lg px-2.5 outline-none w-40"
                style={filterInputStyle}
              />
              <select
                value={protocolFilter}
                onChange={(e) => setProtocolFilter(e.target.value)}
                className="h-8 text-xs rounded-lg px-2.5 outline-none cursor-pointer"
                style={filterInputStyle}
              >
                <option value="">{t('monitor.filter.allProtocols')}</option>
                <option value="remoteFunc">remoteFunc</option>
                <option value="script">script</option>
                <option value="http">http</option>
                <option value="grpc">grpc</option>
                <option value="local">local</option>
                <option value="mcp">mcp</option>
              </select>
            </>
          )}

          {tab === 'workers' && (
            <>
              <select
                value={funcFilter}
                onChange={(e) => setFuncFilter(e.target.value)}
                className="h-8 text-xs rounded-lg px-2.5 outline-none cursor-pointer"
                style={filterInputStyle}
              >
                <option value="">{t('monitor.filter.allFuncs')}</option>
                {(config?.funcs || []).map((fn) => (
                  <option key={fn} value={fn}>
                    {fn}
                  </option>
                ))}
              </select>
              <select
                value={nodeFilter}
                onChange={(e) => setNodeFilter(e.target.value)}
                className="h-8 text-xs rounded-lg px-2.5 outline-none cursor-pointer"
                style={filterInputStyle}
              >
                <option value="">{t('monitor.filter.allNodes')}</option>
                {(config?.nodes || []).map((n) => (
                  <option key={n} value={n}>
                    {n}
                  </option>
                ))}
              </select>
            </>
          )}
        </div>
      </div>

      {/* Warning / Error Banner */}
      {(error || activeWarning) && (
        <div
          className="rounded-xl px-4 py-3 flex items-start gap-2.5 text-xs"
          style={{
            background: error ? 'var(--danger-subtle)' : 'var(--warning-subtle)',
            border: `1px solid ${error ? 'var(--danger)' : 'var(--warning)'}`,
            color: 'var(--text-primary)',
          }}
        >
          <AlertTriangle
            size={15}
            className="mt-0.5 flex-shrink-0"
            style={{ color: error ? 'var(--danger)' : 'var(--warning)' }}
          />
          <div>{error || activeWarning}</div>
        </div>
      )}

      {/* TAB 1: TASK DIMENSION */}
      {tab === 'tasks' && (
        <div className="space-y-6">
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            <KpiCard
              label={t('monitor.tasks.kpi.concurrency')}
              value={String(Math.round(taskData?.summary.activeConcurrency ?? 0))}
              sub={t('monitor.tasks.kpi.concurrencySub')}
              icon={Activity}
              trend={extractSparkline(taskData?.concurrency, 0)}
            />
            <KpiCard
              label={t('monitor.tasks.kpi.overdue')}
              value={String(Math.round(taskData?.summary.pendingOverdue ?? 0))}
              sub={t('monitor.tasks.kpi.overdueSub', { count: Math.round(taskData?.summary.pendingScheduled ?? 0) })}
              icon={Zap}
              tone={(taskData?.summary.pendingOverdue ?? 0) > 50 ? 'warn' : 'default'}
              trend={extractSparkline(taskData?.concurrency, 1)}
            />
            <KpiCard
              label={t('monitor.tasks.kpi.queueP95')}
              value={fmtDuration(taskData?.summary.queueP95Sec ?? 0)}
              sub={t('monitor.tasks.kpi.queueP95Sub', { val: fmtDuration(taskData?.summary.execP95Sec ?? 0) })}
              icon={Clock}
              trend={extractSparkline(taskData?.queueDuration, 1)}
            />
            <KpiCard
              label={t('monitor.tasks.kpi.successRate')}
              value={`${(taskData?.summary.successRate ?? 0).toFixed(1)}%`}
              sub={t('monitor.tasks.kpi.successRateSub', { count: Math.round(taskData?.summary.totalCompleted ?? 0) })}
              icon={CheckCircle2}
              trend={extractSparkline(taskData?.throughput, 0)}
              tone={
                (taskData?.summary.totalCompleted ?? 0) === 0
                  ? 'default'
                  : (taskData?.summary.successRate ?? 0) >= 99
                    ? 'good'
                    : (taskData?.summary.successRate ?? 0) >= 95
                      ? 'warn'
                      : 'danger'
              }
            />
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
            <EChartCard
              title={t('monitor.tasks.chart.queueTitle')}
              subtitle="first_run_time - max(create_time, execute_time)"
              series={taskData?.queueDuration}
              timeRange={taskTimeRange}
              unit="s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.tasks.chart.execTitle')}
              subtitle="finish_time - first_run_time"
              series={taskData?.execDuration}
              timeRange={taskTimeRange}
              unit="s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.tasks.chart.concurrencyTitle')}
              subtitle={t('monitor.tasks.chart.concurrencySub')}
              series={taskData?.concurrency}
              timeRange={taskTimeRange}
              area
              stacked
              loading={loading}
            />
            <EChartCard
              title={t('monitor.tasks.chart.throughputTitle')}
              subtitle={t('monitor.tasks.chart.throughputSub')}
              series={taskData?.throughput}
              timeRange={taskTimeRange}
              unit="/s"
              area
              loading={loading}
            />
          </div>
        </div>
      )}

      {/* TAB 2: SUBTASK DIMENSION */}
      {tab === 'subtasks' && (
        <div className="space-y-6">
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            <KpiCard
              label={t('monitor.subtasks.kpi.running')}
              value={String(Math.round(subtaskData?.summary.runningConcurrency ?? 0))}
              sub={t('monitor.subtasks.kpi.runningSub', { count: Math.round(subtaskData?.summary.waitingConcurrency ?? 0) })}
              icon={Layers}
            />
            <KpiCard
              label={t('monitor.subtasks.kpi.queueP95')}
              value={fmtDuration(subtaskData?.summary.queueP95Sec ?? 0)}
              sub={t('monitor.subtasks.kpi.queueP95Sub')}
              icon={Clock}
            />
            <KpiCard
              label={t('monitor.subtasks.kpi.execP95')}
              value={fmtDuration(subtaskData?.summary.execP95Sec ?? 0)}
              sub={t('monitor.subtasks.kpi.execP95Sub')}
              icon={Gauge}
            />
            <KpiCard
              label={t('monitor.subtasks.kpi.busyRate')}
              value={`${(subtaskData?.summary.busyRequeueRate ?? 0).toFixed(2)}/s`}
              sub={t('monitor.subtasks.kpi.busyRateSub', { count: Math.round(subtaskData?.summary.receiverQueueDepth ?? 0) })}
              icon={Zap}
              tone={(subtaskData?.summary.busyRequeueRate ?? 0) > 1 ? 'warn' : 'default'}
            />
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
            <EChartCard
              title={t('monitor.subtasks.chart.queueTitle')}
              subtitle={t('monitor.subtasks.chart.queueSub')}
              series={subtaskData?.queueDuration}
              timeRange={subtaskTimeRange}
              unit="s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.subtasks.chart.execTitle')}
              subtitle={t('monitor.subtasks.chart.execSub')}
              series={subtaskData?.execDuration}
              timeRange={subtaskTimeRange}
              unit="s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.subtasks.chart.concurrencyTitle')}
              subtitle={t('monitor.subtasks.chart.concurrencySub')}
              series={subtaskData?.concurrency}
              timeRange={subtaskTimeRange}
              area
              stacked
              loading={loading}
            />
            <EChartCard
              title={t('monitor.subtasks.chart.busyTitle')}
              subtitle={t('monitor.subtasks.chart.busySub')}
              series={subtaskData?.busyRequeue}
              timeRange={subtaskTimeRange}
              unit="/s"
              area
              loading={loading}
            />
          </div>

          {/* Top Subtasks Table */}
          <div className="surface-card overflow-hidden">
            <div className="px-5 py-4 flex items-center justify-between" style={{ borderBottom: '1px solid var(--border-subtle)' }}>
              <div>
                <h3 className="text-[14px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                  {t('monitor.subtasks.top.title')}
                </h3>
                <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                  {t('monitor.subtasks.top.sub')}
                </p>
              </div>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-xs text-left">
                <thead>
                  <tr style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}>
                    <th className="py-2.5 px-5 font-semibold">{t('monitor.subtasks.top.colFlow')}</th>
                    <th className="py-2.5 px-4 font-semibold">{t('monitor.subtasks.top.colSubtask')}</th>
                    <th className="py-2.5 px-4 font-semibold text-right">{t('monitor.subtasks.top.colQueueP95')}</th>
                    <th className="py-2.5 px-4 font-semibold text-right">{t('monitor.subtasks.top.colExecP95')}</th>
                    <th className="py-2.5 px-5 font-semibold text-right">{t('monitor.subtasks.top.colBusyCount')}</th>
                  </tr>
                </thead>
                <tbody>
                  {(subtaskData?.topSubtasks || []).length === 0 ? (
                    <tr>
                      <td colSpan={5} className="py-8 text-center" style={{ color: 'var(--text-muted)' }}>
                        {t('monitor.subtasks.top.empty')}
                      </td>
                    </tr>
                  ) : (
                    (subtaskData?.topSubtasks || []).map((row) => (
                      <tr
                        key={`${row.taskName}/${row.subtaskName}`}
                        className="transition-colors hover:bg-[var(--bg-hover)]"
                        style={{ borderTop: '1px solid var(--border-subtle)', color: 'var(--text-primary)' }}
                      >
                        <td className="py-3 px-5 font-medium">{row.taskName}</td>
                        <td className="py-3 px-4 font-mono">{row.subtaskName}</td>
                        <td className="py-3 px-4 text-right font-mono tabular-nums">{fmtDuration(row.queueP95Sec)}</td>
                        <td className="py-3 px-4 text-right font-mono tabular-nums">{fmtDuration(row.execP95Sec)}</td>
                        <td className="py-3 px-5 text-right font-mono tabular-nums">{Math.round(row.busyCount)}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}

      {/* TAB 3: REMOTEFUNC WORKER DIMENSION */}
      {tab === 'workers' && (
        <div className="space-y-6">
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            <KpiCard
              label={t('monitor.workers.kpi.online')}
              value={`${workerData?.summary.onlineNodes ?? 0} / ${workerData?.summary.totalNodes ?? 0}`}
              sub={t('monitor.workers.kpi.onlineSub', { count: workerData?.summary.offlineNodes ?? 0 })}
              icon={Server}
              tone={(workerData?.summary.offlineNodes ?? 0) > 0 ? 'warn' : 'good'}
            />
            <KpiCard
              label={t('monitor.workers.kpi.saturation')}
              value={`${(workerData?.summary.saturationPct ?? 0).toFixed(1)}%`}
              sub={t('monitor.workers.kpi.saturationSub', {
                active: workerData?.summary.totalActive ?? 0,
                max: workerData?.summary.totalMax ?? 0,
              })}
              icon={Gauge}
              tone={
                (workerData?.summary.saturationPct ?? 0) >= 85
                  ? 'danger'
                  : (workerData?.summary.saturationPct ?? 0) >= 70
                    ? 'warn'
                    : 'default'
              }
            />
            <KpiCard
              label={t('monitor.workers.kpi.callP95')}
              value={fmtDuration(workerData?.summary.callP95Sec ?? 0)}
              sub={t('monitor.workers.kpi.callP95Sub')}
              icon={Clock}
            />
            <KpiCard
              label={t('monitor.workers.kpi.errorRate')}
              value={`${(workerData?.summary.callErrorRate ?? 0).toFixed(2)}%`}
              sub={t('monitor.workers.kpi.errorRateSub')}
              icon={AlertTriangle}
              tone={(workerData?.summary.callErrorRate ?? 0) > 5 ? 'danger' : 'default'}
            />
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
            <EChartCard
              title={t('monitor.workers.chart.saturationTitle')}
              subtitle={t('monitor.workers.chart.saturationSub')}
              series={workerData?.funcSaturation}
              timeRange={workerTimeRange}
              unit="%"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.workers.chart.callDurationTitle')}
              subtitle={t('monitor.workers.chart.callDurationSub')}
              series={workerData?.callDuration}
              timeRange={workerTimeRange}
              unit="s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.workers.chart.callRateTitle')}
              subtitle={t('monitor.workers.chart.callRateSub')}
              series={workerData?.callRate}
              timeRange={workerTimeRange}
              unit="/s"
              area
              loading={loading}
            />
            <EChartCard
              title={t('monitor.workers.chart.failoverTitle')}
              subtitle={t('monitor.workers.chart.failoverSub')}
              series={workerData?.failoverRate}
              timeRange={workerTimeRange}
              unit="/s"
              area
              loading={loading}
            />
          </div>

          {/* Live Worker Nodes Table */}
          <div className="surface-card overflow-hidden">
            <div className="px-5 py-4 flex items-center justify-between" style={{ borderBottom: '1px solid var(--border-subtle)' }}>
              <div>
                <h3 className="text-[14px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                  {t('monitor.workers.table.title')}
                </h3>
                <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                  {t('monitor.workers.table.sub')}
                </p>
              </div>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-xs text-left">
                <thead>
                  <tr style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}>
                    <th className="py-2.5 px-5 font-semibold">{t('monitor.workers.table.colNodeId')}</th>
                    <th className="py-2.5 px-4 font-semibold">{t('monitor.workers.table.colStatus')}</th>
                    <th className="py-2.5 px-4 font-semibold">{t('monitor.workers.table.colAddress')}</th>
                    <th className="py-2.5 px-4 font-semibold">{t('monitor.workers.table.colNodeConcurrency')}</th>
                    <th className="py-2.5 px-4 font-semibold">{t('monitor.workers.table.colFuncConcurrency')}</th>
                    <th className="py-2.5 px-5 font-semibold text-right">{t('monitor.workers.table.colLastHeartbeat')}</th>
                  </tr>
                </thead>
                <tbody>
                  {(workerData?.nodes || []).length === 0 ? (
                    <tr>
                      <td colSpan={6} className="py-8 text-center" style={{ color: 'var(--text-muted)' }}>
                        {t('monitor.workers.table.empty')}
                      </td>
                    </tr>
                  ) : (
                    (workerData?.nodes || []).map((node) => {
                      const pct =
                        node.maxConcurrency > 0
                          ? Math.min(100, (node.activeCount / node.maxConcurrency) * 100)
                          : 0;
                      return (
                        <tr
                          key={node.nodeId}
                          className="transition-colors hover:bg-[var(--bg-hover)]"
                          style={{ borderTop: '1px solid var(--border-subtle)', color: 'var(--text-primary)' }}
                        >
                          <td className="py-3 px-5 font-semibold font-mono">{node.nodeId}</td>
                          <td className="py-3 px-4">
                            <Badge variant={node.status === 'online' ? 'success' : 'danger'} dot>
                              {node.status}
                            </Badge>
                          </td>
                          <td className="py-3 px-4 font-mono" style={{ color: 'var(--text-secondary)' }}>
                            {node.address}
                          </td>
                          <td className="py-3 px-4 w-48">
                            <div className="flex items-center justify-between mb-1 font-mono tabular-nums">
                              <span>
                                {node.activeCount} / {node.maxConcurrency || '∞'}
                              </span>
                              {node.maxConcurrency > 0 && <span>{pct.toFixed(0)}%</span>}
                            </div>
                            {node.maxConcurrency > 0 && (
                              <div
                                className="w-full h-1.5 rounded-full overflow-hidden"
                                style={{ background: 'var(--bg-tertiary)' }}
                              >
                                <div
                                  className="h-full rounded-full transition-all"
                                  style={{
                                    width: `${pct}%`,
                                    background:
                                      pct >= 85
                                        ? 'var(--danger)'
                                        : pct >= 70
                                          ? 'var(--warning)'
                                          : 'var(--accent-primary)',
                                  }}
                                />
                              </div>
                            )}
                          </td>
                          <td className="py-3 px-4">
                            <div className="flex flex-wrap gap-1.5">
                              {(node.functions || []).map((fn) => {
                                const fa = node.funcActiveCounts?.[fn] ?? 0;
                                const fm = node.funcMaxConcurrency?.[fn] ?? 0;
                                return (
                                  <span
                                    key={fn}
                                    className="px-2 py-0.5 rounded-md font-mono text-[11px] tabular-nums"
                                    style={{
                                      background: 'var(--bg-tertiary)',
                                      color: 'var(--text-primary)',
                                      border: '1px solid var(--border-subtle)',
                                    }}
                                  >
                                    {fn}: {fa}/{fm || '∞'}
                                  </span>
                                );
                              })}
                            </div>
                          </td>
                          <td className="py-3 px-5 text-right font-mono tabular-nums" style={{ color: 'var(--text-secondary)' }}>
                            {fmtHeartbeat(node.lastHeartbeat, t)}
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
