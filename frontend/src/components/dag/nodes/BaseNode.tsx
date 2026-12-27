import { memo, useState, type ReactNode } from 'react';
import { Handle, Position } from '@xyflow/react';
import { getNodeStateColor } from '../../../utils/stateColor';

export interface BaseNodeData extends Record<string, unknown> {
  label: string;
  nodeType: string;
  protocol?: string;
  config?: Record<string, unknown>;
  state?: string;
  progress?: number;
  icon?: string;
  selected?: boolean;
  children?: ReactNode;
}

interface BaseNodeProps {
  data: BaseNodeData;
  /** Sculpted terminal capsule variant for start/end nodes */
  terminal?: 'start' | 'end';
  /** Optional inset vertical accent rail (e.g. branch decision nodes) */
  leftRailColor?: string;
  /** Quiet muted subtitle shown under the node title */
  subtitle?: string;
  /** Optional top-right inline tag (e.g. ASYNC indicator) */
  headerBadge?: ReactNode;
  icon?: ReactNode;
  /** Middle content zone (mono endpoint/expression well) */
  extra?: ReactNode;
  /** Flush bottom telemetry strip separated by hairline divider */
  footer?: ReactNode;
}

function BaseNode({
  data,
  terminal,
  leftRailColor,
  subtitle,
  headerBadge,
  icon,
  extra,
  footer,
}: BaseNodeProps) {
  const state = data.state || 'pending';
  const stateColor = getNodeStateColor(state);
  const isSelected = data.selected === true;
  const [isHovered, setIsHovered] = useState(false);

  const isActive = state === 'running' || state === 'waiting';
  const hasState = state !== 'pending';
  const progress = typeof data.progress === 'number' ? Math.max(0, Math.min(100, data.progress)) : 0;

  const handleStyle: React.CSSProperties = isSelected
    ? {
        background: 'var(--accent-primary)',
        borderColor: 'var(--node-bg)',
      }
    : {};

  if (terminal) {
    const isStart = terminal === 'start';
    const bg = isStart ? 'var(--node-terminal-start-bg)' : 'var(--node-terminal-end-bg)';
    const fg = isStart ? 'var(--node-terminal-start-fg)' : 'var(--node-terminal-end-fg)';
    const dot = isStart ? 'var(--node-terminal-start-dot)' : 'var(--node-terminal-end-dot)';
    const border = isSelected
      ? 'var(--node-selected-border)'
      : isStart
        ? 'var(--node-terminal-start-border)'
        : isHovered
          ? 'var(--node-border-hover)'
          : 'var(--node-border)';
    const shadow = isSelected
      ? 'var(--node-shadow-selected)'
      : isHovered
        ? 'var(--node-shadow-hover)'
        : 'var(--node-shadow)';

    return (
      <div
        className="relative inline-flex items-center justify-center gap-2 min-w-[104px] h-[38px] px-4 rounded-full cursor-pointer select-none transition-all duration-150"
        style={{
          background: bg,
          color: fg,
          border: `1px solid ${border}`,
          boxShadow: shadow,
        }}
        onMouseEnter={() => setIsHovered(true)}
        onMouseLeave={() => setIsHovered(false)}
      >
        {!isStart && (
          <Handle
            type="target"
            position={Position.Top}
            className="!w-[9px] !h-[9px] !border-[1.75px] hover:!scale-125 dag-handle"
            style={handleStyle}
          />
        )}

        <span
          className={`w-2 h-2 flex-shrink-0 ${isStart ? 'rounded-full' : 'rounded-[2px]'}`}
          style={{
            background: hasState ? stateColor.border : dot,
            boxShadow: isStart
              ? `0 0 0 3px color-mix(in srgb, ${dot} 22%, transparent)`
              : `0 0 0 3px color-mix(in srgb, ${dot} 14%, transparent)`,
          }}
        />
        <span className="text-[12.5px] font-semibold tracking-[-0.01em] whitespace-nowrap">
          {data.label}
        </span>

        {isStart && (
          <Handle
            type="source"
            position={Position.Bottom}
            className="!w-[9px] !h-[9px] !border-[1.75px] hover:!scale-125 dag-handle"
            style={handleStyle}
          />
        )}
      </div>
    );
  }

  const borderColor = isSelected
    ? 'var(--node-selected-border)'
    : hasState
      ? stateColor.border
      : isHovered
        ? 'var(--node-border-hover)'
        : 'var(--node-border)';

  const boxShadow = isSelected
    ? 'var(--node-shadow-selected)'
    : isActive
      ? undefined
      : isHovered
        ? 'var(--node-shadow-hover)'
        : hasState && stateColor.glow !== 'none'
          ? stateColor.glow
          : 'var(--node-shadow)';

  return (
    <div
      className={`relative w-[276px] rounded-[12px] cursor-pointer select-none ${isActive ? 'animate-pulse-glow' : ''}`}
      style={{
        background: 'var(--node-bg)',
        border: `1px solid ${borderColor}`,
        boxShadow,
        transition: 'border-color 150ms ease, box-shadow 150ms ease, transform 150ms ease',
      }}
      onMouseEnter={() => setIsHovered(true)}
      onMouseLeave={() => setIsHovered(false)}
    >
      {leftRailColor && (
        <div
          className="pointer-events-none absolute left-0 top-3 bottom-3 w-[2.5px] rounded-r-full"
          style={{ background: hasState ? stateColor.border : leftRailColor }}
        />
      )}

      {data.nodeType !== 'start' && (
        <Handle
          type="target"
          position={Position.Top}
          className="!w-[9px] !h-[9px] !border-[1.75px] hover:!scale-125 dag-handle"
          style={handleStyle}
        />
      )}

      {/* Header + Body */}
      <div className="px-3.5 pt-3 pb-3">
        <div className="flex items-center gap-2.5">
          {icon && <div className="flex-shrink-0 flex items-center">{icon}</div>}

          <div className="flex-1 min-w-0">
            <div className="flex items-center justify-between gap-2">
              <div
                className="text-[13px] font-semibold leading-tight tracking-[-0.018em] truncate"
                style={{ color: 'var(--text-primary)' }}
                title={data.label}
              >
                {data.label}
              </div>
              {headerBadge ? (
                <div className="flex-shrink-0">{headerBadge}</div>
              ) : hasState ? (
                <span
                  className="w-2 h-2 rounded-full flex-shrink-0"
                  title={state}
                  style={{ background: stateColor.border }}
                />
              ) : null}
            </div>
            {subtitle && (
              <div
                className="text-[11px] leading-tight mt-0.5 truncate"
                style={{ color: 'var(--text-muted)' }}
              >
                {subtitle}
              </div>
            )}
          </div>
        </div>

        {extra && <div className="mt-2.5">{extra}</div>}

        {(isActive || (progress > 0 && progress < 100)) && (
          <div
            className="mt-2.5 h-1 w-full rounded-full overflow-hidden"
            style={{ background: 'var(--bg-tertiary)' }}
          >
            {state === 'waiting' && progress === 0 ? (
              <div
                className="h-full w-1/3 rounded-full animate-indeterminate"
                style={{ background: 'var(--purple)' }}
              />
            ) : (
              <div
                className="h-full rounded-full transition-all duration-300"
                style={{ width: `${progress}%`, background: stateColor.border }}
              />
            )}
          </div>
        )}
      </div>

      {/* Flush bottom telemetry bar */}
      {footer && (
        <div
          className="px-3.5 py-1.5 rounded-b-[11px]"
          style={{
            background: 'var(--node-footer)',
            borderTop: '1px solid var(--node-divider)',
          }}
        >
          {footer}
        </div>
      )}

      {data.nodeType !== 'end' && (
        <Handle
          type="source"
          position={Position.Bottom}
          className="!w-[9px] !h-[9px] !border-[1.75px] hover:!scale-125 dag-handle"
          style={handleStyle}
        />
      )}
    </div>
  );
}

export default memo(BaseNode);
