import {
  BaseEdge,
  getSmoothStepPath,
  type EdgeProps,
  type Edge,
} from '@xyflow/react';
import { getEdgeColor } from '../../../utils/stateColor';

export function ControlEdge({
  id, sourceX, sourceY, targetX, targetY,
  sourcePosition, targetPosition, style,
}: EdgeProps<Edge<{ edgeType?: string; expr?: string }>>) {
  const colors = getEdgeColor('control');
  const [edgePath] = getSmoothStepPath({
    sourceX, sourceY, targetX, targetY,
    sourcePosition, targetPosition,
    borderRadius: 8,
  });
  return (
    <BaseEdge
      id={id}
      path={edgePath}
      style={{ ...style, stroke: colors.stroke, strokeWidth: 1.75, opacity: 0.72 }}
    />
  );
}

export function DataEdge({
  id, sourceX, sourceY, targetX, targetY,
  sourcePosition, targetPosition, style,
}: EdgeProps<Edge<{ edgeType?: string; expr?: string }>>) {
  const colors = getEdgeColor('data');
  const [edgePath] = getSmoothStepPath({
    sourceX, sourceY, targetX, targetY,
    sourcePosition, targetPosition,
    borderRadius: 12,
  });
  return (
    <BaseEdge
      id={id}
      path={edgePath}
      style={{
        ...style,
        stroke: colors.stroke,
        strokeWidth: 2,
        strokeDasharray: '6 3',
        animation: 'dashdraw 0.5s linear infinite',
      }}
    />
  );
}

export function MixedEdge({
  id, sourceX, sourceY, targetX, targetY,
  sourcePosition, targetPosition, style,
}: EdgeProps<Edge<{ edgeType?: string; expr?: string }>>) {
  const colors = getEdgeColor('control+data');
  const [edgePath] = getSmoothStepPath({
    sourceX, sourceY, targetX, targetY,
    sourcePosition, targetPosition,
    borderRadius: 10,
  });
  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        style={{ ...style, stroke: colors.stroke, strokeWidth: 3 }}
      />
      <BaseEdge
        id={`${id}-overlay`}
        path={edgePath}
        style={{
          ...style,
          stroke: '#f59e0b',
          strokeWidth: 1,
          strokeDasharray: '4 4',
          opacity: 0.6,
        }}
      />
    </>
  );
}
