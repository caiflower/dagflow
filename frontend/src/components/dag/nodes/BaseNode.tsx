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
  /** Solid color used for border hover, handle dot, and icon shadow */
  accentColor: string;
  /** CSS background (solid or linear-gradient) for the solid icon tile */
  iconBg: string;
  /** Subtle muted subtitle / tag shown alongside or under the title */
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
  const glowColor = stateColor.glow !== 'none' ? stateColor.glow.split(' ').pop() : undefined;

  const borderColor = isSelected
    ? 'var(--node-selected-border)'
    : isHovered
      ? `color-mix(in srgb, ${accentColor} 55%, var(--node-border))`
      : 'var(--node-border)';

  const boxShadow = isSelected
    ? '0 0 0 2.5px color-mix(in srgb, var(--node-selected-border) 20%, transparent), 0 8px 20px rgba(15, 23, 42, 0.08)'
    : isActive
      ? undefined
      : isHovered
        ? '0 8px 22px rgba(15, 23, 42, 0.09)'
        : stateColor.glow !== 'none'
          ? stateColor.glow
          : '0 1px 3px rgba(15, 23, 42, 0.05), 0 4px 12px rgba(15, 23, 42, 0.03)';

  const handleStyle: React.CSSProperties = {
    background: isSelected ? 'var(--node-selected-border)' : accentColor,
    borderColor: 'var(--node-bg)',
    ...(accentColor ? ({ '--handle-accent': accentColor } as React.CSSProperties) : {}),
  };

  return (
    <div
      className={`relative rounded-2xl cursor-pointer select-none ${compact ? 'min-w-[152px] px-3 py-2.5' : 'w-[228px] p-3'} ${isActive ? 'animate-pulse-glow' : ''}`}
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
            className="w-7 h-7 rounded-[9px] flex items-center justify-center flex-shrink-0 text-white"
            style={{
              background: iconBg,
              boxShadow: `0 2px 6px color-mix(in srgb, ${accentColor} 32%, transparent)`,
            }}
          >
            {icon}
          </div>
        )}
        <div className="flex-1 min-w-0">
          <div className="flex items-center justify-between gap-1.5">
            <div
              className="text-[13px] font-semibold leading-tight tracking-[-0.01em] truncate"
              style={{ color: 'var(--text-primary)' }}
            >
              {data.label}
            </div>
            {state !== 'pending' && (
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

      {/* Lightweight inner capsule area */}
      {extra && <div className="mt-2.5">{extra}</div>}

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
