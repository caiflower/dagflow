import type { NodeProps, Node } from '@xyflow/react';
import {
  Clock,
  RotateCw,
  Activity,
  Hourglass,
} from 'lucide-react';
import BaseNode, { type BaseNodeData } from './BaseNode';
import { getProtocolVisual } from './protocolVisual';
import NodeBadgeIcon from './NodeBadgeIcon';
import { useI18n } from '../../../i18n';

function getPrimaryTarget(
  protocol: string,
  config?: Record<string, unknown>,
): { prefix: string; text: string } | null {
  if (!config) return null;
  if (protocol === 'http') {
    const method = config.method ? String(config.method).toUpperCase() : 'POST';
    const url = config.url ? String(config.url) : '';
    return url ? { prefix: method, text: url } : null;
  }
  if (protocol === 'grpc') {
    const svc = config.service ? String(config.service) : '';
    const method = config.method ? String(config.method) : '';
    if (svc && method) return { prefix: 'RPC', text: `${svc}/${method}` };
    return config.address ? { prefix: 'RPC', text: String(config.address) } : null;
  }
  if (protocol === 'script') {
    const code = typeof config.code === 'string' ? config.code.trim().split('\n')[0] : '';
    const snippet = code ? (code.length > 36 ? `${code.slice(0, 36)}…` : code) : 'JavaScript Sandbox';
    return { prefix: 'JS', text: snippet };
  }
  const visual = getProtocolVisual(protocol);
  if (config.funcName) return { prefix: visual.prefix, text: String(config.funcName) };
  if (config.command) return { prefix: visual.prefix, text: String(config.command) };
  if (config.tool) return { prefix: visual.prefix, text: String(config.tool) };
  if (config.url) return { prefix: visual.prefix, text: String(config.url) };
  return null;
}

export function StartNode({ data }: NodeProps<Node<BaseNodeData>>) {
  return <BaseNode data={data} terminal="start" />;
}

export function EndNode({ data }: NodeProps<Node<BaseNodeData>>) {
  return <BaseNode data={data} terminal="end" />;
}

function formatSecondsShort(val: unknown): string {
  const n = Number(val);
  if (!Number.isFinite(n) || n <= 0) return `${val}s`;
  if (n >= 3600 && n % 3600 === 0) return `${n / 3600}h`;
  if (n >= 60 && n % 60 === 0) return `${n / 60}m`;
  return `${n}s`;
}

interface TelemetryItem {
  key: string;
  icon: React.ReactNode;
  value: string;
  title: string;
}

export function TaskNode({ data }: NodeProps<Node<BaseNodeData>>) {
  const { t } = useI18n();
  const protocol = (data.protocol as string) || '';
  const visual = getProtocolVisual(protocol);
  const cfg = data.config;
  const primary = getPrimaryTarget(protocol, cfg);
  const isAsync = cfg?.execMode === 'async';

  const metrics: TelemetryItem[] = [];
  if (cfg?.timeout !== undefined && cfg.timeout !== '') {
    const val = formatSecondsShort(cfg.timeout);
    metrics.push({
      key: 'timeout',
      icon: <Clock size={10} strokeWidth={2} />,
      value: val,
      title: `${t('dag.metric.timeout')}: ${val}`,
    });
  }
  if (cfg?.retry !== undefined && cfg.retry !== '') {
    const interval = cfg.retryInterval !== undefined && cfg.retryInterval !== '' ? `/${cfg.retryInterval}s` : '';
    const val = `${cfg.retry}×${interval}`;
    metrics.push({
      key: 'retry',
      icon: <RotateCw size={10} strokeWidth={2} />,
      value: val,
      title: `${t('dag.metric.retry')}: ${val}`,
    });
  }
  if (isAsync && cfg?.taskTimeout !== undefined && cfg.taskTimeout !== '') {
    const val = formatSecondsShort(cfg.taskTimeout);
    metrics.push({
      key: 'taskTimeout',
      icon: <Hourglass size={10} strokeWidth={2} />,
      value: val,
      title: t('dag.node.taskTimeout', { val }),
    });
  }
  if (isAsync && cfg?.heartbeatTimeout !== undefined && cfg.heartbeatTimeout !== '') {
    const val = formatSecondsShort(cfg.heartbeatTimeout);
    metrics.push({
      key: 'heartbeat',
      icon: <Activity size={10} strokeWidth={2} />,
      value: val,
      title: t('dag.node.heartbeatTimeout', { val }),
    });
  }

  return (
    <BaseNode
      data={data}
      subtitle={visual.label}
      icon={<NodeBadgeIcon kind={protocol} size={34} />}
      headerBadge={
        isAsync ? (
          <span
            className="inline-flex items-center gap-1 px-1.5 py-[2px] rounded-full text-[9.5px] font-mono font-semibold tracking-[0.04em]"
            style={{
              background: 'color-mix(in srgb, var(--accent-primary) 10%, var(--node-well))',
              color: 'var(--accent-primary)',
              border: '1px solid color-mix(in srgb, var(--accent-primary) 22%, transparent)',
            }}
            title={t('dag.node.async')}
          >
            <span className="w-1.5 h-1.5 rounded-full" style={{ background: 'var(--accent-primary)' }} />
            ASYNC
          </span>
        ) : undefined
      }
      extra={
        primary ? (
          <div
            className="flex items-center gap-2 px-2 py-1.5 rounded-[7px]"
            style={{
              background: 'var(--node-well)',
              border: '1px solid var(--node-divider)',
            }}
            title={`${primary.prefix} ${primary.text}`}
          >
            <span
              className="text-[10px] font-mono font-semibold flex-shrink-0 px-1.5 py-[1px] rounded-[4px] tracking-[0.02em]"
              style={{
                background: `color-mix(in srgb, ${visual.accent} 11%, transparent)`,
                color: visual.accent,
              }}
            >
              {primary.prefix}
            </span>
            <span
              className="text-[11px] font-mono tabular-nums truncate"
              style={{ color: 'var(--text-primary)' }}
            >
              {primary.text}
            </span>
          </div>
        ) : null
      }
      footer={
        metrics.length > 0 ? (
          <div className="flex items-center gap-2.5 overflow-hidden text-[10.5px] font-mono tabular-nums">
            {metrics.map((m, idx) => (
              <div
                key={m.key}
                className="inline-flex items-center gap-1 min-w-0 flex-shrink-0"
                style={{ color: 'var(--text-secondary)' }}
                title={m.title}
              >
                {idx > 0 && (
                  <span
                    className="w-px h-2.5 mr-1.5"
                    style={{ background: 'var(--border-subtle)' }}
                  />
                )}
                <span className="opacity-65 flex items-center">{m.icon}</span>
                <span>{m.value}</span>
              </div>
            ))}
          </div>
        ) : undefined
      }
    />
  );
}

export function BranchNode({ data }: NodeProps<Node<BaseNodeData>>) {
  const { t } = useI18n();
  const protocol = (data.protocol as string) || '';
  const target = getPrimaryTarget(protocol, data.config);
  const summary = data.config?.condition
    ? String(data.config.condition)
    : target
      ? target.text
      : '';

  return (
    <BaseNode
      data={data}
      leftRailColor="var(--proto-branch)"
      subtitle={protocol ? `${t('dag.node.branch')} · ${protocol}` : t('dag.node.branch')}
      icon={<NodeBadgeIcon kind="branch" size={34} />}
      extra={
        <div
          className="flex items-center gap-2 px-2.5 py-1.5 rounded-[7px]"
          style={{
            background: 'var(--node-well)',
            border: '1px solid var(--node-divider)',
          }}
          title={summary || t('dag.node.routeBranch')}
        >
          <span
            className="text-[10px] font-mono font-semibold flex-shrink-0 tracking-[0.03em]"
            style={{ color: 'var(--proto-branch)' }}
          >
            IF
          </span>
          <span
            className="text-[11px] font-mono truncate"
            style={{ color: summary ? 'var(--text-primary)' : 'var(--text-muted)' }}
          >
            {summary || t('dag.node.conditionalRoute')}
          </span>
        </div>
      }
    />
  );
}
