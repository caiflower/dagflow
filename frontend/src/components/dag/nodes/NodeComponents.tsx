import type { NodeProps, Node } from '@xyflow/react';
import { Play, Square, Settings, GitBranch, Globe, Radio, Terminal, Link, RadioTower, Code2 } from 'lucide-react';
import BaseNode, { type BaseNodeData } from './BaseNode';
import { useI18n } from '../../../i18n';

interface ProtocolVisual {
  accent: string;
  gradient: string;
  label: string;
  prefix: string;
}

function getProtocolVisual(protocol: string): ProtocolVisual {
  switch (protocol) {
    case 'remoteFunc':
      return {
        accent: '#7c3aed',
        gradient: 'linear-gradient(135deg, #8b5cf6 0%, #6d28d9 100%)',
        label: 'Remote Function',
        prefix: 'ƒ',
      };
    case 'http':
      return {
        accent: '#2563eb',
        gradient: 'linear-gradient(135deg, #3b82f6 0%, #1d4ed8 100%)',
        label: 'HTTP Request',
        prefix: 'HTTP',
      };
    case 'grpc':
      return {
        accent: '#0891b2',
        gradient: 'linear-gradient(135deg, #06b6d4 0%, #0e7490 100%)',
        label: 'gRPC Call',
        prefix: 'RPC',
      };
    case 'local':
      return {
        accent: '#0d9488',
        gradient: 'linear-gradient(135deg, #14b8a6 0%, #0f766e 100%)',
        label: 'Local Command',
        prefix: '$',
      };
    case 'script':
      return {
        accent: '#d97706',
        gradient: 'linear-gradient(135deg, #f59e0b 0%, #b45309 100%)',
        label: 'Local Script (JS)',
        prefix: 'JS',
      };
    case 'mcp':
      return {
        accent: '#c026d3',
        gradient: 'linear-gradient(135deg, #d946ef 0%, #a21caf 100%)',
        label: 'MCP Tool',
        prefix: 'MCP',
      };
    default:
      return {
        accent: '#3b82f6',
        gradient: 'linear-gradient(135deg, #60a5fa 0%, #2563eb 100%)',
        label: protocol || 'Task',
        prefix: '•',
      };
  }
}

function renderProtocolIcon(protocol: string) {
  switch (protocol) {
    case 'http':
      return <Globe size={14} strokeWidth={2.2} />;
    case 'grpc':
      return <Radio size={14} strokeWidth={2.2} />;
    case 'local':
      return <Terminal size={14} strokeWidth={2.2} />;
    case 'script':
      return <Code2 size={14} strokeWidth={2.2} />;
    case 'mcp':
      return <Link size={14} strokeWidth={2.2} />;
    case 'remoteFunc':
      return <RadioTower size={14} strokeWidth={2.2} />;
    default:
      return <Settings size={14} strokeWidth={2.2} />;
  }
}

function getPrimaryTarget(protocol: string, config?: Record<string, unknown>): string | null {
  if (!config) return null;
  if (protocol === 'http') {
    const method = config.method ? String(config.method) : 'POST';
    const url = config.url ? String(config.url) : '';
    return url ? `${method} ${url}` : null;
  }
  if (protocol === 'grpc') {
    const svc = config.service ? String(config.service) : '';
    const method = config.method ? String(config.method) : '';
    if (svc && method) return `${svc}/${method}`;
    return config.address ? String(config.address) : null;
  }
  if (protocol === 'script') {
    const code = typeof config.code === 'string' ? config.code.trim().split('\n')[0] : '';
    return code ? (code.length > 36 ? `${code.slice(0, 36)}…` : code) : 'JavaScript Sandbox';
  }
  if (config.funcName) return String(config.funcName);
  if (config.command) return String(config.command);
  if (config.tool) return String(config.tool);
  if (config.url) return String(config.url);
  return null;
}

export function StartNode({ data }: NodeProps<Node<BaseNodeData>>) {
  return (
    <BaseNode
      data={data}
      compact
      accentColor="#10b981"
      iconBg="linear-gradient(135deg, #34d399 0%, #059669 100%)"
      icon={<Play size={13} fill="currentColor" strokeWidth={2} />}
    />
  );
}

export function EndNode({ data }: NodeProps<Node<BaseNodeData>>) {
  return (
    <BaseNode
      data={data}
      compact
      accentColor="#f43f5e"
      iconBg="linear-gradient(135deg, #fb7185 0%, #e11d48 100%)"
      icon={<Square size={11} fill="currentColor" strokeWidth={2} />}
    />
  );
}

function formatSecondsShort(val: unknown): string {
  const n = Number(val);
  if (!Number.isFinite(n) || n <= 0) return `${val}s`;
  if (n >= 3600 && n % 3600 === 0) return `${n / 3600}h`;
  if (n >= 60 && n % 60 === 0) return `${n / 60}m`;
  return `${n}s`;
}

export function TaskNode({ data }: NodeProps<Node<BaseNodeData>>) {
  const { t } = useI18n();
  const protocol = (data.protocol as string) || '';
  const visual = getProtocolVisual(protocol);
  const cfg = data.config;
  const primary = getPrimaryTarget(protocol, cfg);
  const isAsync = cfg?.execMode === 'async';

  const pills: { label: string; accent?: boolean }[] = [];
  if (isAsync) {
    pills.push({ label: 'ASYNC', accent: true });
    if (cfg?.taskTimeout !== undefined && cfg.taskTimeout !== '') {
      pills.push({ label: t('dag.node.taskTimeout', { val: formatSecondsShort(cfg.taskTimeout) }) });
    }
    if (cfg?.heartbeatTimeout !== undefined && cfg.heartbeatTimeout !== '') {
      pills.push({ label: t('dag.node.heartbeatTimeout', { val: formatSecondsShort(cfg.heartbeatTimeout) }) });
    }
  }
  if (cfg?.timeout !== undefined && cfg.timeout !== '') {
    pills.push({ label: `${cfg.timeout}s` });
  }
  if (cfg?.retry !== undefined && cfg.retry !== '') {
    const interval = cfg.retryInterval !== undefined && cfg.retryInterval !== '' ? `/${cfg.retryInterval}s` : '';
    pills.push({ label: `${cfg.retry}×${interval}` });
  }

  return (
    <BaseNode
      data={data}
      accentColor={visual.accent}
      iconBg={visual.gradient}
      subtitle={isAsync ? `${visual.label} · ${t('dag.node.async')}` : visual.label}
      icon={renderProtocolIcon(protocol)}
      extra={
        primary || pills.length > 0 ? (
          <div className="space-y-1.5">
            {primary && (
              <div
                className="flex items-center gap-1.5 px-2.5 py-1.5 rounded-[var(--radius-sm)]"
                style={{
                  background: 'var(--bg-primary)',
                  border: '1px solid var(--border-subtle)',
                }}
                title={primary}
              >
                <span
                  className="text-[10px] font-mono font-semibold flex-shrink-0"
                  style={{ color: visual.accent }}
                >
                  {visual.prefix}
                </span>
                <span
                  className="text-[11px] font-mono tabular-nums truncate"
                  style={{ color: 'var(--text-primary)' }}
                >
                  {primary}
                </span>
              </div>
            )}
            {pills.length > 0 && (
              <div className="flex items-center gap-1.5 flex-wrap">
                {pills.map((pill) => (
                  <span
                    key={pill.label}
                    className={`text-[10px] font-mono tabular-nums px-1.5 py-0.5 rounded-[var(--radius-sm)]${pill.accent ? ' font-semibold' : ''}`}
                    style={
                      pill.accent
                        ? {
                            background: 'var(--purple-subtle)',
                            color: 'var(--purple)',
                          }
                        : {
                            background: 'var(--bg-tertiary)',
                            color: 'var(--text-secondary)',
                          }
                    }
                  >
                    {pill.label}
                  </span>
                ))}
              </div>
            )}
          </div>
        ) : null
      }
    />
  );
}

export function BranchNode({ data }: NodeProps<Node<BaseNodeData>>) {
  const { t } = useI18n();
  const protocol = (data.protocol as string) || '';
  const summary = data.config?.condition
    ? String(data.config.condition)
    : getPrimaryTarget(protocol, data.config);

  return (
    <BaseNode
      data={data}
      accentColor="#f59e0b"
      iconBg="linear-gradient(135deg, #fbbf24 0%, #d97706 100%)"
      subtitle={protocol ? `${t('dag.node.branch')} · ${protocol}` : t('dag.node.branch')}
      icon={<GitBranch size={14} strokeWidth={2.2} />}
      extra={
        <div
          className="flex items-center justify-between gap-2 px-2.5 py-1.5 rounded-[var(--radius-sm)]"
          style={{
            background: 'var(--bg-primary)',
            border: '1px solid var(--border-subtle)',
          }}
          title={summary || t('dag.node.routeBranch')}
        >
          <span
            className="text-[10px] font-mono font-semibold px-1.5 py-0.5 rounded-[5px] flex-shrink-0"
            style={{
              background: 'color-mix(in srgb, #f59e0b 16%, transparent)',
              color: '#d97706',
            }}
          >
            ROUTE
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
