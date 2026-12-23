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
  /** Solid color used for top accent bar, border hover, and handles */
  accentColor: string;
  /** CSS background (solid or linear-gradient) for the icon tile */
  iconBg: string;
  /** Subtle muted subtitle / tag shown under the title */
  subtitle?: string;
  /** Compact mode for Start/End entry/exit nodes */
  compact?: boolean;
  icon?: ReactNode;
  extra?: ReactNode;
}

function BaseNode({
  data,
  accentColor,
  iconBg,
  subtitle,
  compact = false,
  icon,
  extra,
}: BaseNodeProps) {
  const state = data.state || 'pending';
  const stateColor = getNodeStateColor(state);
  const isSelected = data.selected === true;
  const [isHovered, setIsHovered] = useState(false);

  const isActive = state === 'running' || state === 'waiting';
  const hasState = state !== 'pending';
  const progress = typeof data.progress === 'number' ? Math.max(0, Math.min(100, data.progress)) : 0;
  const glowColor = stateColor.glow !== 'none' ? stateColor.glow.split(' ').pop() : undefined;

  const topAccent = hasState ? stateColor.border : accentColor;

  const borderColor = isSelected
    ? 'var(--node-selected-border)'
    : hasState
      ? stateColor.border
      : isHovered
        ? `color-mix(in srgb, ${accentColor} 55%, var(--node-border))`
        : 'var(--node-border)';

  const boxShadow = isSelected
    ? '0 0 0 2.5px color-mix(in srgb, var(--node-selected-border) 22%, transparent), var(--shadow-md)'
    : isActive
      ? undefined
      : isHovered
        ? 'var(--shadow-card-hover)'
        : stateColor.glow !== 'none'
          ? stateColor.glow
          : 'var(--shadow-sm)';

  const handleStyle: React.CSSProperties = {
    background: isSelected ? 'var(--node-selected-border)' : topAccent,
    borderColor: 'var(--node-bg)',
    ...(accentColor ? ({ '--handle-accent': accentColor } as React.CSSProperties) : {}),
  };

  return (
    <div
      className={`relative rounded-[var(--radius-lg)] cursor-pointer select-none ${compact ? 'min-w-[160px] px-3 py-2.5' : 'w-[244px] p-3'} ${isActive ? 'animate-pulse-glow' : ''}`}
      style={{
        background: 'var(--node-bg)',
        border: `1px solid ${borderColor}`,
        boxShadow,
        transition: 'border-color 150ms ease, box-shadow 150ms ease',
        ...(isActive && glowColor ? ({ '--glow-color': glowColor } as React.CSSProperties) : {}),
      }}
      onMouseEnter={() => setIsHovered(true)}
      onMouseLeave={() => setIsHovered(false)}
    >
      {/* Precision top accent bar */}
      <div
        className="pointer-events-none absolute top-0 left-3 right-3 h-[2px] rounded-b-full opacity-85"
        style={{ background: topAccent }}
      />

      {data.nodeType !== 'start' && (
        <Handle
          type="target"
          position={Position.Top}
          className="!w-2.5 !h-2.5 !border-2 !transition-transform !duration-150 hover:!scale-125 dag-handle"
          style={handleStyle}
        />
      )}

      {/* Header row */}
      <div className="flex items-center gap-2.5">
        {icon && (
          <div
            className="w-7 h-7 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0 text-white"
            style={{
              background: iconBg,
              boxShadow: `0 2px 6px color-mix(in srgb, ${accentColor} 28%, transparent)`,
            }}
          >
            {icon}
          </div>
        )}
        <div className="flex-1 min-w-0">
          <div className="flex items-center justify-between gap-1.5">
            <div
              className="text-[13px] font-semibold leading-tight tracking-[-0.015em] truncate"
              style={{ color: 'var(--text-primary)' }}
            >
              {data.label}
            </div>
            {hasState && (
              <span
                className="w-2 h-2 rounded-full flex-shrink-0"
                title={state}
                style={{ background: stateColor.border }}
              />
            )}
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

      {/* Inner technical capsule */}
      {extra && <div className="mt-2.5">{extra}</div>}

      {/* Inline progress bar for active async/running nodes */}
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

      {data.nodeType !== 'end' && (
        <Handle
          type="source"
          position={Position.Bottom}
          className="!w-2.5 !h-2.5 !border-2 !transition-transform !duration-150 hover:!scale-125 dag-handle"
          style={handleStyle}
        />
      )}
    </div>
  );
}

export default memo(BaseNode);
