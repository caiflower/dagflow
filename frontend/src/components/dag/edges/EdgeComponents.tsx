import {
  BaseEdge,
  getSmoothStepPath,
  type EdgeProps,
  type Edge,
} from '@xyflow/react';

export interface DAGEdgeData extends Record<string, unknown> {
  edgeType?: string;
  expr?: string;
  highlighted?: boolean;
  dimmed?: boolean;
}

function getEdgeVisualState(data?: DAGEdgeData, selected?: boolean) {
  const isHighlighted = Boolean(selected || data?.highlighted);
  const isDimmed = Boolean(data?.dimmed && !isHighlighted);
  return { isHighlighted, isDimmed };
}

function TargetChevron({
  x,
  y,
  color,
  opacity,
}: {
  x: number;
  y: number;
  color: string;
  opacity: number;
}) {
  return (
    <path
      d={`M ${x - 3.5} ${y - 10.5} L ${x} ${y - 6.5} L ${x + 3.5} ${y - 10.5}`}
      fill="none"
      stroke={color}
      strokeWidth={1.5}
      strokeLinecap="round"
      strokeLinejoin="round"
      opacity={opacity}
    />
  );
}

export function ControlEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  selected,
  data,
}: EdgeProps<Edge<DAGEdgeData>>) {
  const { isHighlighted, isDimmed } = getEdgeVisualState(data, selected);
  const stroke = isHighlighted ? 'var(--edge-active)' : 'var(--edge-control)';
  const opacity = isDimmed ? 0.68 : 1;
  const [edgePath] = getSmoothStepPath({
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
    borderRadius: 18,
  });

  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        style={{
          stroke,
          strokeWidth: isHighlighted ? 2 : 1.6,
          opacity,
        }}
      />
      <TargetChevron x={targetX} y={targetY} color={stroke} opacity={opacity} />
      {isHighlighted && (
        <g>
          <circle r="4.8" fill="var(--edge-active)" opacity="0.2">
            <animateMotion dur="2s" repeatCount="indefinite" path={edgePath} />
          </circle>
          <circle r="2.3" fill="var(--edge-active)" opacity="0.95">
            <animateMotion dur="2s" repeatCount="indefinite" path={edgePath} />
          </circle>
        </g>
      )}
    </>
  );
}

export function DataEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  selected,
  data,
}: EdgeProps<Edge<DAGEdgeData>>) {
  const { isHighlighted, isDimmed } = getEdgeVisualState(data, selected);
  const stroke = isHighlighted ? 'var(--edge-active)' : 'var(--edge-data)';
  const opacity = isDimmed ? 0.65 : 0.95;
  const [edgePath] = getSmoothStepPath({
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
    borderRadius: 18,
  });

  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        style={{
          stroke,
          strokeWidth: isHighlighted ? 2 : 1.6,
          strokeDasharray: '4 4',
          opacity,
        }}
      />
      <TargetChevron x={targetX} y={targetY} color={stroke} opacity={opacity} />
      <circle
        r={isHighlighted ? '2.4' : '2'}
        fill={stroke}
        opacity={isHighlighted ? '0.95' : '0.8'}
      >
        <animateMotion
          dur={isHighlighted ? '1.8s' : '3.4s'}
          repeatCount="indefinite"
          path={edgePath}
        />
      </circle>
    </>
  );
}

export function MixedEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  selected,
  data,
}: EdgeProps<Edge<DAGEdgeData>>) {
  const { isHighlighted, isDimmed } = getEdgeVisualState(data, selected);
  const stroke = isHighlighted ? 'var(--edge-active)' : 'var(--edge-mixed)';
  const opacity = isDimmed ? 0.68 : 0.95;
  const [edgePath] = getSmoothStepPath({
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
    borderRadius: 18,
  });

  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        style={{
          stroke,
          strokeWidth: isHighlighted ? 2 : 1.65,
          opacity,
        }}
      />
      <TargetChevron x={targetX} y={targetY} color={stroke} opacity={opacity} />
      <g>
        {isHighlighted && (
          <circle r="4.8" fill="var(--edge-active)" opacity="0.2">
            <animateMotion dur="1.75s" repeatCount="indefinite" path={edgePath} />
          </circle>
        )}
        <circle
          r={isHighlighted ? '2.4' : '2'}
          fill="var(--edge-active)"
          opacity={isHighlighted ? '0.95' : '0.72'}
        >
          <animateMotion
            dur={isHighlighted ? '1.75s' : '3.2s'}
            repeatCount="indefinite"
            path={edgePath}
          />
        </circle>
      </g>
    </>
  );
}
