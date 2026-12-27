import { useEffect, useState, useCallback } from 'react';
import { toast } from '../store/toastStore';
import { Play, Zap, Clock, ChevronDown, ChevronRight, ChevronLeft, Terminal, Globe, Radio, RadioTower, Code2, Search, X, Filter, RotateCcw, Copy, Check } from 'lucide-react';
import { useExecutionStore, isExecutionActive } from '../store';
import { useFlowStore } from '../store';
import { flowApi, executionApi, ApiError } from '../api/client';
import type { FlowNode, NodeInput, Execution, NodeStatus } from '../types';
import Button from '../components/ui/Button';
import PageHeader from '../components/layout/PageHeader';
import Badge from '../components/ui/Badge';
import { TextArea } from '../components/ui/Input';
import { stateBadgeVariant } from '../utils/stateColor';
import { useI18n } from '../i18n';

function formatDuration(ms: number): string {
  if (!ms || ms <= 0) return '-';
  if (ms < 1000) return `${ms}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.floor(ms / 60000)}m ${Math.round((ms % 60000) / 1000)}s`;
}

function formatJson(str: string): string {
  if (!str) return '-';
  try {
    return JSON.stringify(JSON.parse(str), null, 2);
  } catch {
    return str;
  }
}

function renderProtocolIcon(protocol: string) {
  switch (protocol) {
    case 'http':
      return <Globe size={11} />;
    case 'grpc':
      return <Radio size={11} />;
    case 'remoteFunc':
      return <RadioTower size={11} />;
    case 'script':
      return <Code2 size={11} />;
    default:
      return <Terminal size={11} />;
  }
}

function CopyJsonButton({ text }: { text: string }) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    navigator.clipboard?.writeText(formatJson(text)).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    }).catch(() => {});
  };

  return (
    <button
      type="button"
      onClick={handleCopy}
      className="icon-btn px-1.5 py-0.5 gap-1 text-[11px]"
      title={t('executions.copyJson')}
    >
      {copied ? <Check size={12} style={{ color: 'var(--success)' }} /> : <Copy size={12} />}
      <span>{copied ? t('executions.copied') : t('executions.copyJson')}</span>
    </button>
  );
}

interface TimelineBounds {
  minStart: number;
  totalSpanMs: number;
}

function parseTs(ts?: string): number | null {
  if (!ts) return null;
  const n = Date.parse(ts);
  return Number.isFinite(n) ? n : null;
}

function NodeDetailPanel({ node, timeline }: { node: NodeStatus; timeline: TimelineBounds | null }) {
  const { t } = useI18n();
  const [expanded, setExpanded] = useState(false);
  const progress = Math.max(0, Math.min(100, node.progress ?? 0));
  const isWaiting = node.state === 'waiting';
  const showProgressBar = isWaiting || progress > 0 || Boolean(node.progress_message);
  const hasDetails = Boolean(node.input || node.output || node.duration_ms > 0 || node.start_time || node.progress_message);

  let barLeftPct = 0;
  let barWidthPct = 0;
  if (timeline && timeline.totalSpanMs > 0) {
    const startTs = parseTs(node.start_time);
    const dur = node.duration_ms > 0 ? node.duration_ms : 0;
    if (startTs !== null) {
      const rawLeft = ((startTs - timeline.minStart) / timeline.totalSpanMs) * 100;
      const rawWidth = (dur / timeline.totalSpanMs) * 100;
      barWidthPct = Math.max(2.5, Math.min(100, rawWidth));
      barLeftPct = Math.max(0, Math.min(100 - barWidthPct, rawLeft));
    } else if (dur > 0) {
      barWidthPct = Math.max(2.5, Math.min(100, (dur / timeline.totalSpanMs) * 100));
    }
  }

  const barColor =
    node.state === 'failed'
      ? 'var(--danger)'
      : node.state === 'succeeded'
        ? 'var(--success)'
        : node.state === 'cancelled'
          ? 'var(--warning)'
          : node.state === 'waiting'
            ? 'var(--purple)'
            : 'var(--accent-primary)';

  return (
    <div
      className="rounded-[var(--radius-md)] overflow-hidden transition-all duration-150"
      style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
    >
      <button
        type="button"
        className="w-full grid grid-cols-[minmax(0,1fr)_auto] md:grid-cols-[minmax(0,1fr)_180px_64px_104px] items-center gap-3 px-3 py-2.5 text-left hover:bg-[var(--bg-hover)]"
        onClick={() => hasDetails && setExpanded(!expanded)}
        style={{ cursor: hasDetails ? 'pointer' : 'default' }}
      >
        {/* Col 1: Node identity */}
        <div className="flex items-center gap-2.5 min-w-0">
          {hasDetails ? (
            expanded ? <ChevronDown size={14} style={{ color: 'var(--text-muted)' }} className="shrink-0" /> : <ChevronRight size={14} style={{ color: 'var(--text-muted)' }} className="shrink-0" />
          ) : (
            <div className="shrink-0" style={{ width: 14 }} />
          )}
          <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[var(--radius-sm)] shrink-0" style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}>
            {node.node_type || 'task'}
          </span>
          <span className="text-sm font-medium truncate" style={{ color: 'var(--text-primary)' }}>{node.name}</span>
          {node.protocol && (
            <span className="hidden sm:flex items-center gap-1 text-xs font-mono shrink-0" style={{ color: 'var(--text-muted)' }}>
              {renderProtocolIcon(node.protocol)}
              {node.protocol}
            </span>
          )}
        </div>

        {/* Col 2: Fixed-width aligned Gantt waterfall track (omitted for start/end boundary nodes) */}
        <div className="hidden md:flex items-center">
          {node.node_type !== 'start' && node.node_type !== 'end' && timeline && timeline.totalSpanMs > 0 ? (
            <div
              className="w-full h-2.5 rounded-full relative overflow-hidden"
              style={{
                background: 'var(--border-subtle)',
                boxShadow: 'inset 0 0 0 1px var(--border-default)',
              }}
              title={node.duration_ms > 0 ? formatDuration(node.duration_ms) : undefined}
            >
              {barWidthPct > 0 && (
                <div
                  className="absolute top-0 bottom-0 rounded-full"
                  style={{
                    left: `${barLeftPct}%`,
                    width: `${barWidthPct}%`,
                    background: barColor,
                  }}
                />
              )}
            </div>
          ) : null}
        </div>

        {/* Col 3: Fixed-width duration / progress column */}
        <div className="hidden md:flex items-center justify-end gap-1.5 text-xs font-mono tabular-nums">
          {showProgressBar && progress > 0 && progress < 100 ? (
            <span className="font-medium" style={{ color: 'var(--purple)' }}>
              {progress}%
            </span>
          ) : (
            <span style={{ color: 'var(--text-muted)' }}>
              {node.duration_ms > 0 ? formatDuration(node.duration_ms) : '—'}
            </span>
          )}
        </div>

        {/* Col 4: Fixed-width status badge (also holds duration on mobile) */}
        <div className="flex items-center justify-end gap-2">
          <span className="md:hidden text-xs font-mono tabular-nums" style={{ color: 'var(--text-muted)' }}>
            {node.duration_ms > 0 ? formatDuration(node.duration_ms) : ''}
          </span>
          <Badge variant={stateBadgeVariant[node.state] || 'default'} dot>
            {node.state}
          </Badge>
        </div>
      </button>

      {showProgressBar && (
        <div className="px-3 pb-2.5 pt-0.5 space-y-1">
          <div className="h-1.5 w-full rounded-full overflow-hidden" style={{ background: 'var(--bg-tertiary)' }}>
            {isWaiting && progress === 0 ? (
              <div
                className="h-full w-1/3 rounded-full animate-indeterminate"
                style={{ background: 'var(--purple)' }}
              />
            ) : (
              <div
                className="h-full rounded-full transition-all duration-300"
                style={{
                  width: `${progress}%`,
                  background: node.state === 'failed' ? 'var(--danger)' : node.state === 'succeeded' ? 'var(--success)' : node.state === 'cancelled' ? 'var(--warning)' : 'var(--purple)',
                }}
              />
            )}
          </div>
          <div className="flex items-center justify-between gap-2 text-[11px]" style={{ color: 'var(--text-muted)' }}>
            <span className="truncate">
              {node.progress_message || (isWaiting ? t('executions.waitingAsync') : '')}
            </span>
            {isWaiting && progress === 0 && (
              <span className="shrink-0 font-mono" style={{ color: 'var(--purple)' }}>async</span>
            )}
          </div>
        </div>
      )}

      {expanded && hasDetails && (
        <div className="px-3 pb-3 space-y-2.5" style={{ borderTop: '1px solid var(--border-subtle)' }}>
          {node.start_time && (
            <div className="flex items-center gap-2 pt-2">
              <Clock size={12} style={{ color: 'var(--text-muted)' }} />
              <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
                {node.start_time} → {node.end_time || '-'}
              </span>
            </div>
          )}
          {node.progress_message && (
            <div>
              <div className="text-xs font-medium mb-1" style={{ color: 'var(--purple)' }}>
                Progress{progress > 0 ? ` (${progress}%)` : ''}
              </div>
              <pre className="text-xs p-2 rounded-[var(--radius-sm)] overflow-x-auto max-h-24 whitespace-pre-wrap" style={{ background: 'var(--bg-secondary)', color: 'var(--text-primary)' }}>
                {node.progress_message}
              </pre>
            </div>
          )}
          {node.input && (
            <div>
              <div className="flex items-center justify-between mb-1">
                <span className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>Input</span>
                <CopyJsonButton text={node.input} />
              </div>
              <pre
                className="text-xs font-mono p-2.5 rounded-[var(--radius-sm)] overflow-x-auto max-h-36 whitespace-pre-wrap"
                style={{
                  background: 'var(--bg-secondary)',
                  border: '1px solid var(--border-subtle)',
                  color: 'var(--text-primary)',
                }}
              >
                {formatJson(node.input)}
              </pre>
            </div>
          )}
          {node.output && (
            <div>
              <div className="flex items-center justify-between mb-1">
                <span className="text-xs font-medium" style={{ color: node.state === 'failed' ? 'var(--danger)' : node.state === 'cancelled' ? 'var(--warning)' : 'var(--text-muted)' }}>
                  {node.state === 'failed' ? 'Error' : node.state === 'cancelled' ? 'Cancelled' : 'Output'}
                </span>
                <CopyJsonButton text={node.output} />
              </div>
              <pre
                className="text-xs font-mono p-2.5 rounded-[var(--radius-sm)] overflow-x-auto max-h-48 whitespace-pre-wrap"
                style={{
                  background: 'var(--bg-secondary)',
                  border: '1px solid var(--border-subtle)',
                  color: 'var(--text-primary)',
                }}
              >
                {formatJson(node.output)}
              </pre>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function ExecutionDetail({ exec }: { exec: Execution }) {
  const { t } = useI18n();
  const nodes = exec.nodes || [];

  let minStart = Infinity;
  let maxEnd = -Infinity;
  let sumDuration = 0;
  for (const n of nodes) {
    if (n.node_type === 'start' || n.node_type === 'end') continue;
    const st = parseTs(n.start_time);
    const dur = n.duration_ms > 0 ? n.duration_ms : 0;
    if (st !== null) {
      minStart = Math.min(minStart, st);
      const et = dur > 0 ? st + dur : (parseTs(n.end_time) ?? st);
      maxEnd = Math.max(maxEnd, et);
    }
    if (dur > 0) sumDuration += dur;
  }

  const totalSpanMs = Number.isFinite(minStart) && maxEnd > minStart ? maxEnd - minStart : sumDuration;
  const timeline: TimelineBounds | null =
    totalSpanMs > 0
      ? { minStart: Number.isFinite(minStart) ? minStart : 0, totalSpanMs }
      : null;

  return (
    <div className="surface-card p-5 animate-slide-up">
      <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
        <div className="flex items-center gap-2.5 min-w-0">
          <h3 className="font-semibold text-sm tracking-[-0.015em] truncate" style={{ color: 'var(--text-primary)' }}>
            {exec.flow_name}
          </h3>
          <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
            {t('executions.timeline')}
          </span>
        </div>
        <div className="flex items-center gap-2.5 flex-wrap">
          {totalSpanMs > 0 && (
            <span className="text-xs font-mono tabular-nums" style={{ color: 'var(--text-secondary)' }}>
              {t('executions.totalDuration')}: {formatDuration(totalSpanMs)}
            </span>
          )}
          {exec.task_id && (
            <span className="text-xs font-mono" style={{ color: 'var(--text-muted)' }}>
              task: {exec.task_id}
            </span>
          )}
          <Badge variant={stateBadgeVariant[exec.state] || 'default'} dot>
            {exec.state}
          </Badge>
        </div>
      </div>
      <div className="mb-4">
        <div className="flex justify-between text-xs mb-1.5" style={{ color: 'var(--text-muted)' }}>
          <span>{t('executions.overallProgress')}</span>
          <span className="font-mono tabular-nums">{Math.max(0, Math.min(100, exec.progress ?? 0))}%</span>
        </div>
        <div className="h-1.5 rounded-full overflow-hidden" style={{ background: 'var(--bg-tertiary)' }}>
          <div
            className="h-full rounded-full transition-all"
            style={{ width: `${Math.max(0, Math.min(100, exec.progress ?? 0))}%`, background: exec.state === 'failed' ? 'var(--danger)' : 'var(--success)' }}
          />
        </div>
      </div>
      {timeline && timeline.totalSpanMs > 0 && nodes.length > 0 && (
        <div
          className="hidden md:grid md:grid-cols-[minmax(0,1fr)_180px_64px_104px] items-center gap-3 px-3 pb-1.5 text-[11px] font-mono tabular-nums"
          style={{ color: 'var(--text-muted)' }}
        >
          <span />
          <div className="flex items-center justify-between">
            <span>0s</span>
            <span>{formatDuration(timeline.totalSpanMs)}</span>
          </div>
          <span />
          <span />
        </div>
      )}
      <div className="space-y-1.5">
        {nodes.map((n) => (
          <NodeDetailPanel key={n.id} node={n} timeline={timeline} />
        ))}
      </div>
    </div>
  );
}

export default function ExecutionPage() {
  const { t } = useI18n();
  const { executions, execDetails, currentExec, runFlow, setExecDetail, loadExecutions, pollExecution, stopPolling, stopAllPolling, total } = useExecutionStore();
  const { flows, loadFlows } = useFlowStore();
  const [page, setPage] = useState(1);
  const pageSize = 20;
  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  const [selectedFlowId, setSelectedFlowId] = useState<string | null>(null);
  const [running, setRunning] = useState(false);
  const [flowNodes, setFlowNodes] = useState<FlowNode[]>([]);
  const [nodeInputs, setNodeInputs] = useState<Record<string, string>>({});
  const [expandedExecId, setExpandedExecId] = useState<string | null>(null);
  const [expandedExec, setExpandedExec] = useState<Execution | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [filterFlowId, setFilterFlowId] = useState<string | null>(null);
  const [searchId, setSearchId] = useState('');
  const [searchError, setSearchError] = useState('');
  const [retryingExecId, setRetryingExecId] = useState<string | null>(null);
  const [cancellingExecId, setCancellingExecId] = useState<string | null>(null);

  const handleCancel = async (execId: string, e: React.MouseEvent) => {
    e.stopPropagation();
    setCancellingExecId(execId);
    try {
      const result = await executionApi.cancel(execId);
      if (result.success) {
        const baseMsg = t('executions.toast.cancelled', { count: result.cancelled_subtasks_count });
        const hasExtraDetail = Boolean(result.message) && !result.message.startsWith('Execution cancelled successfully') && !result.message.startsWith('Execution already cancelled');
        toast.success(hasExtraDetail ? `${baseMsg}: ${result.message}` : baseMsg);
        await loadExecutions(page, pageSize, filterFlowId || undefined);
        let latestExec: Execution | null = null;
        if (expandedExecId === execId || currentExec?.id === execId) {
          latestExec = await executionApi.get(execId);
          if (expandedExecId === execId) {
            setExpandedExec(latestExec);
          }
          setExecDetail(latestExec);
        }
        // In-flight subtasks may still be settling; keep polling until the execution is inactive.
        if (latestExec && isExecutionActive(latestExec)) {
          pollExecution(execId);
        } else {
          stopPolling(execId);
        }
      } else {
        toast.error(result.message || t('executions.toast.cancelFailed'));
      }
    } catch (err) {
      const msg = err instanceof ApiError ? err.message : t('executions.toast.cancelFailed');
      toast.error(msg);
    } finally {
      setCancellingExecId(null);
    }
  };

  const handleRetry = async (execId: string, e: React.MouseEvent) => {
    e.stopPropagation(); // Prevent expanding the execution detail
    setRetryingExecId(execId);
    try {
      const result = await executionApi.retry(execId);
      if (result.success) {
        toast.success(t('executions.toast.retried', { count: result.reset_subtasks_count }));
        // Reload the execution to show updated state
        await loadExecutions(page, pageSize, filterFlowId || undefined);
        // If this execution is expanded, refresh its detail
        if (expandedExecId === execId) {
          const exec = await executionApi.get(execId);
          setExpandedExec(exec);
          setExecDetail(exec);
          if (isExecutionActive(exec)) {
            pollExecution(execId);
          }
        }
      } else {
        toast.error(result.message || t('executions.toast.retryFailed'));
      }
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('executions.toast.retryFailed');
      toast.error(msg);
    } finally {
      setRetryingExecId(null);
    }
  };

  const handleSearchExec = async () => {
    const id = searchId.trim();
    if (!id) return;
    setSearchError('');
    try {
      const exec = await executionApi.get(id);
      setExpandedExecId(exec.id);
      setExpandedExec(exec);
      setExecDetail(exec);
      if (isExecutionActive(exec)) {
        pollExecution(exec.id);
      }
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : 'Failed to load execution';
      toast.error(msg);
    }
  };

  const handleClearSearch = () => {
    setSearchId('');
    setSearchError('');
  };

  useEffect(() => { loadExecutions(page, pageSize, filterFlowId || undefined); }, [loadExecutions, page, filterFlowId]);
  useEffect(() => { loadFlows(); }, [loadFlows]);
  useEffect(() => () => { stopAllPolling(); }, [stopAllPolling]);

  useEffect(() => {
    if (!selectedFlowId) return;
    let cancelled = false;
    flowApi.get(selectedFlowId).then((flow) => {
      if (cancelled) return;
      try {
        const nodes: FlowNode[] = JSON.parse(flow.nodes_json || '[]');
        setFlowNodes(nodes.filter((n) => n.type === 'task' || n.type === 'branch'));
      } catch {
        setFlowNodes([]);
      }
      setNodeInputs({});
    }).catch((e) => {
      if (cancelled) return;
      const msg = e instanceof ApiError ? e.message : 'Failed to load flow';
      toast.error(msg);
      setFlowNodes([]);
    });
    return () => {
      cancelled = true;
    };
  }, [selectedFlowId]);

  const handleRun = async () => {
    if (!selectedFlowId) return;
    setRunning(true);
    try {
      const inputs: NodeInput[] = Object.entries(nodeInputs)
        .filter(([, v]) => v.trim() !== '')
        .map(([nodeName, input]) => ({ node_name: nodeName, input }));
      await runFlow(selectedFlowId, inputs.length > 0 ? inputs : undefined);
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : 'Failed to run flow';
      toast.error(msg);
    } finally {
      setRunning(false);
    }
  };

  const updateInput = useCallback((nodeName: string, value: string) => {
    setNodeInputs((prev) => ({ ...prev, [nodeName]: value }));
  }, []);

  const handleExpandExec = async (execId: string) => {
    if (expandedExecId === execId) {
      if (currentExec?.id !== execId) {
        stopPolling(execId);
      }
      setExpandedExecId(null);
      setExpandedExec(null);
      return;
    }
    setExpandedExecId(execId);
    setLoadingDetail(true);
    try {
      const exec = await executionApi.get(execId);
      setExpandedExec(exec);
      setExecDetail(exec);
      if (isExecutionActive(exec)) {
        pollExecution(execId);
      }
    } finally {
      setLoadingDetail(false);
    }
  };

  const displayedExpandedExec = expandedExecId
    ? (currentExec?.id === expandedExecId ? currentExec : execDetails[expandedExecId] || expandedExec)
    : null;

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7 space-y-6">
      <PageHeader
        title={t('executions.title')}
        bottomBorder
      />

      {/* Run Section */}
      <div className="surface-card p-5">
        <div className="flex items-center gap-3">
          <Play size={15} style={{ color: 'var(--accent-primary)', flexShrink: 0 }} />
          <select
            value={selectedFlowId || ''}
            onChange={(e) => {
              const nextId = e.target.value || null;
              setSelectedFlowId(nextId);
              if (!nextId) {
                setFlowNodes([]);
                setNodeInputs({});
              }
            }}
            className="px-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none transition-all min-w-[180px]"
            style={{
              background: 'var(--bg-input)',
              borderColor: 'var(--border-default)',
              color: 'var(--text-primary)',
            }}
            onFocus={(e) => { e.currentTarget.style.borderColor = 'var(--accent-primary)'; }}
            onBlur={(e) => { e.currentTarget.style.borderColor = 'var(--border-default)'; }}
          >
            <option value="">{t('executions.selectFlow')}</option>
            {flows.map((f) => <option key={f.id} value={f.id}>{f.name}</option>)}
          </select>
          <Button
            size="sm"
            onClick={handleRun}
            disabled={!selectedFlowId}
            loading={running}
          >
            <Play size={14} />
            {running ? t('executions.running') : t('executions.run')}
          </Button>
        </div>

        {/* Node Inputs (inline) */}
        {flowNodes.length > 0 && (
          <div className="mt-4 pt-4 space-y-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
            <div className="flex items-center gap-2 mb-2">
              <Zap size={14} style={{ color: 'var(--accent-primary)' }} />
              <span className="text-xs font-semibold" style={{ color: 'var(--text-secondary)' }}>{t('executions.nodeInputs')}</span>
            </div>
            {flowNodes.map((node) => {
              const isAsync = node.config?.execMode === 'async';
              const meta = [node.protocol || node.type, isAsync ? 'async' : ''].filter(Boolean).join(' · ');
              return (
                <TextArea
                  key={node.id}
                  label={`${node.name} (${meta})`}
                  value={nodeInputs[node.name] || ''}
                  onChange={(e) => updateInput(node.name, e.target.value)}
                  rows={2}
                  placeholder={t('executions.nodeInputPlaceholder', { name: node.name })}
                />
              );
            })}
          </div>
        )}
      </div>

      {/* Current execution (auto-expanded) */}
      {currentExec && expandedExecId !== currentExec.id && (
        <div className="mb-6">
          <ExecutionDetail exec={currentExec} />
        </div>
      )}

      {/* Toolbar: Search + Filter + Count */}
      <div
        className="flex items-center gap-2 mb-3 p-2 rounded-[var(--radius-md)]"
        style={{ background: 'var(--bg-secondary)', border: '1px solid var(--border-subtle)' }}
      >
        {/* ID Search */}
        <div className="relative flex-1 max-w-sm">
          <Search size={13} className="absolute left-2.5 top-1/2 -translate-y-1/2" style={{ color: 'var(--text-muted)' }} />
          <input
            type="text"
            value={searchId}
            onChange={(e) => { setSearchId(e.target.value); setSearchError(''); }}
            onKeyDown={(e) => e.key === 'Enter' && handleSearchExec()}
            placeholder={t('executions.searchIdPlaceholder')}
            className="w-full pl-7 pr-7 py-1.5 text-xs rounded-[var(--radius-sm)] border outline-none transition-all"
            style={{
              background: 'var(--bg-input)',
              borderColor: searchError ? 'var(--danger)' : 'var(--border-subtle)',
              color: 'var(--text-primary)',
            }}
            onFocus={(e) => { e.currentTarget.style.borderColor = searchError ? 'var(--danger)' : 'var(--accent-primary)'; }}
            onBlur={(e) => { e.currentTarget.style.borderColor = searchError ? 'var(--danger)' : 'var(--border-subtle)'; }}
          />
          {searchId && (
            <button
              className="absolute right-2 top-1/2 -translate-y-1/2 p-0.5 rounded"
              style={{ color: 'var(--text-muted)' }}
              onClick={handleClearSearch}
            >
              <X size={12} />
            </button>
          )}
        </div>
        {/* Flow Filter */}
        <div className="flex items-center gap-1.5">
          <Filter size={12} style={{ color: 'var(--text-muted)', flexShrink: 0 }} />
          <select
            value={filterFlowId || ''}
            onChange={(e) => { setFilterFlowId(e.target.value ? e.target.value : null); setPage(1); }}
            className="px-2.5 py-1.5 text-xs rounded-[var(--radius-sm)] border outline-none transition-all"
            style={{
              background: 'var(--bg-input)',
              borderColor: filterFlowId ? 'var(--accent-primary)' : 'var(--border-subtle)',
              color: 'var(--text-primary)',
            }}
          >
            <option value="">{t('monitor.filter.allFlows')}</option>
            {flows.map((f) => <option key={f.id} value={f.id}>{f.name}</option>)}
          </select>
          {filterFlowId && (
            <button
              className="p-1 rounded-[var(--radius-sm)] transition-colors"
              style={{ color: 'var(--text-muted)' }}
              onClick={() => { setFilterFlowId(null); setPage(1); }}
            >
              <X size={12} />
            </button>
          )}
        </div>
        {/* Separator */}
        <div className="w-px h-4 mx-1" style={{ background: 'var(--border-subtle)' }} />
        {/* Count + Error */}
        <span className="text-xs whitespace-nowrap" style={{ color: 'var(--text-muted)' }}>
          {total > 0 ? t('executions.totalCount', { count: total }) : ''}
        </span>
        {searchError && (
          <span className="text-xs whitespace-nowrap" style={{ color: 'var(--danger)' }}>{searchError}</span>
        )}
      </div>
      <div className="space-y-2">
        {executions.map((exec) => (
          <div key={exec.id}>
            <div
              className="flex items-center justify-between px-4 py-3 rounded-[var(--radius-md)] transition-all duration-150 cursor-pointer"
              style={{
                background: expandedExecId === exec.id ? 'var(--bg-tertiary, var(--bg-secondary))' : 'var(--bg-secondary)',
                border: `1px solid ${expandedExecId === exec.id ? 'var(--accent-primary)' : 'var(--border-subtle)'}`,
              }}
              onClick={() => handleExpandExec(exec.id)}
              onMouseEnter={(e) => {
                if (expandedExecId !== exec.id) {
                  e.currentTarget.style.borderColor = 'var(--border-default)';
                  e.currentTarget.style.boxShadow = 'var(--shadow-sm)';
                }
              }}
              onMouseLeave={(e) => {
                if (expandedExecId !== exec.id) {
                  e.currentTarget.style.borderColor = 'var(--border-subtle)';
                  e.currentTarget.style.boxShadow = '';
                }
              }}
            >
              <div className="flex items-center gap-3">
                <Clock size={14} style={{ color: 'var(--text-muted)' }} />
                <span className="font-medium text-sm" style={{ color: 'var(--text-primary)' }}>{exec.flow_name}</span>
                <span className="text-xs font-mono" style={{ color: 'var(--text-muted)' }}>{exec.id}</span>
                {exec.start_time && (
                  <span className="text-xs" style={{ color: 'var(--text-muted)' }}>{exec.start_time}</span>
                )}
              </div>
              <div className="flex items-center gap-2">
                {isExecutionActive(exec) && (
                  <Button
                    size="sm"
                    variant="secondary"
                    onClick={(e) => handleCancel(exec.id, e)}
                    loading={cancellingExecId === exec.id}
                    disabled={cancellingExecId === exec.id}
                  >
                    <X size={12} />
                    {t('common.cancel')}
                  </Button>
                )}
                {exec.state === 'failed' && (
                  <Button
                    size="sm"
                    variant="secondary"
                    onClick={(e) => handleRetry(exec.id, e)}
                    loading={retryingExecId === exec.id}
                    disabled={retryingExecId === exec.id}
                  >
                    <RotateCcw size={12} />
                    {t('executions.retry')}
                  </Button>
                )}
                <Badge variant={stateBadgeVariant[exec.state] || 'default'} dot>
                  {exec.state}
                </Badge>
                {expandedExecId === exec.id ? <ChevronDown size={14} style={{ color: 'var(--text-muted)' }} /> : <ChevronRight size={14} style={{ color: 'var(--text-muted)' }} />}
              </div>
            </div>
            {/* Expanded detail */}
            {expandedExecId === exec.id && (
              <div className="mt-2 ml-4">
                {loadingDetail && !displayedExpandedExec ? (
                  <div className="text-center py-4 text-sm" style={{ color: 'var(--text-muted)' }}>{t('common.loading')}</div>
                ) : displayedExpandedExec ? (
                  <ExecutionDetail exec={displayedExpandedExec} />
                ) : null}
              </div>
            )}
          </div>
        ))}
        {executions.length === 0 && (
          <div className="text-center py-16 rounded-[var(--radius-lg)]" style={{ background: 'var(--bg-secondary)', border: '1px dashed var(--border-default)' }}>
            <Play size={40} className="mx-auto mb-3" style={{ color: 'var(--text-muted)' }} />
            <p style={{ color: 'var(--text-muted)' }}>{t('executions.empty')}</p>
          </div>
        )}
      </div>

      {/* Pagination */}
      {totalPages > 1 && (
        <div className="flex items-center justify-center gap-3 mt-6 px-1">
          <button
            className="flex items-center gap-1 text-xs px-3 py-1.5 rounded-[var(--radius-sm)] transition-colors"
            style={{ color: page <= 1 ? 'var(--text-muted)' : 'var(--text-secondary)', cursor: page <= 1 ? 'default' : 'pointer', opacity: page <= 1 ? 0.5 : 1 }}
            disabled={page <= 1}
            onClick={() => setPage((p) => Math.max(1, p - 1))}
          >
            <ChevronLeft size={14} /> {t('executions.prevPage')}
          </button>
          <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
            {t('executions.pageIndicator', { page, total: totalPages })}
          </span>
          <button
            className="flex items-center gap-1 text-xs px-3 py-1.5 rounded-[var(--radius-sm)] transition-colors"
            style={{ color: page >= totalPages ? 'var(--text-muted)' : 'var(--text-secondary)', cursor: page >= totalPages ? 'default' : 'pointer', opacity: page >= totalPages ? 0.5 : 1 }}
            disabled={page >= totalPages}
            onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
          >
            {t('executions.nextPage')} <ChevronRight size={14} />
          </button>
        </div>
      )}
    </div>
  );
}
