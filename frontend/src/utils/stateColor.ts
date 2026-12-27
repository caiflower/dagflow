/**
 * 节点/边状态 → 颜色映射
 * 与 theme.css CSS variables 对齐
 */

/** Node type colors aligned with theme.css tokens */
export const nodeTypeColorMap: Record<string, { bg: string; border: string; text: string }> = {
  start:      { bg: 'var(--node-terminal-start-bg)', border: 'var(--node-terminal-start-dot)', text: 'var(--node-terminal-start-fg)' },
  end:        { bg: 'var(--node-terminal-end-bg)', border: 'var(--node-terminal-end-dot)', text: 'var(--node-terminal-end-fg)' },
  task:       { bg: 'var(--node-bg)', border: 'var(--accent-primary)', text: 'var(--text-primary)' },
  branch:     { bg: 'var(--node-bg)', border: 'var(--proto-branch)', text: 'var(--text-primary)' },
  remoteFunc: { bg: 'var(--node-bg)', border: 'var(--proto-remote)', text: 'var(--text-primary)' },
  script:     { bg: 'var(--node-bg)', border: 'var(--proto-script)', text: 'var(--text-primary)' },
};

/** Node runtime state colors */
export const nodeStateColorMap: Record<string, { bg: string; border: string; glow: string }> = {
  pending:   { bg: 'var(--node-bg)', border: 'var(--node-border)', glow: 'none' },
  running:   { bg: 'var(--accent-subtle)', border: 'var(--accent-primary)', glow: '0 0 0 3px var(--accent-subtle)' },
  waiting:   { bg: 'var(--purple-subtle)', border: 'var(--purple)', glow: '0 0 0 3px var(--purple-subtle)' },
  succeeded: { bg: 'var(--success-subtle)', border: 'var(--success)', glow: '0 0 0 2px var(--success-subtle)' },
  failed:    { bg: 'var(--danger-subtle)', border: 'var(--danger)', glow: '0 0 0 3px var(--danger-subtle)' },
  skipped:   { bg: 'var(--node-well)', border: 'var(--border-default)', glow: 'none' },
  cancelled: { bg: 'var(--warning-subtle)', border: 'var(--warning)', glow: 'none' },
};

/** Edge type semantic strokes */
export const edgeColorMap: Record<string, { stroke: string; label?: string }> = {
  control:        { stroke: 'var(--edge-control)' },
  data:           { stroke: 'var(--edge-data)', label: 'data' },
  'control+data': { stroke: 'var(--edge-mixed)' },
};

/** 获取节点类型颜色（带 fallback） */
export function getNodeTypeColor(type: string) {
  return nodeTypeColorMap[type] || nodeTypeColorMap.task;
}

/** 获取节点运行状态颜色（带 fallback） */
export function getNodeStateColor(state: string) {
  return nodeStateColorMap[state] || nodeStateColorMap.pending;
}

/** 获取边颜色（带 fallback） */
export function getEdgeColor(type: string) {
  return edgeColorMap[type] || edgeColorMap.control;
}

/** 状态 Badge 变体映射（对应 Badge 组件的 variant） */
export const stateBadgeVariant: Record<string, 'success' | 'danger' | 'warning' | 'info' | 'default' | 'purple'> = {
  pending:   'default',
  running:   'info',
  waiting:   'purple',
  succeeded: 'success',
  failed:    'danger',
  skipped:   'default',
  cancelled: 'warning',
  archived:  'warning',
};

/** 启用/禁用 Badge 变体 */
export function statusBadgeVariant(status: number): 'success' | 'danger' {
  return status === 1 ? 'success' : 'danger';
}

/** 协议图标名称映射（返回 Lucide icon name） */
export const protocolIconMap: Record<string, string> = {
  http:  'Globe',
  grpc:  'Radio',
  local: 'Terminal',
  mcp:   'Link',
  remoteFunc: 'Radio',
  script: 'Code2',
};

/** 获取协议图标名称（带 fallback） */
export function getProtocolIcon(protocol: string): string {
  return protocolIconMap[protocol] || 'Settings';
}
