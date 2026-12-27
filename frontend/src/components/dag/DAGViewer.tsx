import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  ReactFlow,
  Background,
  BackgroundVariant,
  MiniMap,
  Panel,
  useReactFlow,
  useViewport,
  type Connection,
  type Node,
  type Edge,
  type OnNodesChange,
  type OnEdgesChange,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import {
  Plus,
  Minus,
  GitBranch,
  Play,
  Square,
  Box,
  Check,
} from 'lucide-react';
import { nodeTypes } from './nodes';
import { edgeTypes } from './edges';
import { useI18n, type TranslationKey } from '../../i18n';
import type { FlowNode } from '../../types';

interface DAGViewerProps {
  nodes: Node[];
  edges: Edge[];
  mode?: 'editor' | 'preview';
  onNodesChange: OnNodesChange;
  onEdgesChange: OnEdgesChange;
  onConnect?: (params: Connection) => void;
  onNodeClick?: (nodeId: string) => void;
  onPaneClick?: () => void;
  onAddNode?: (type: FlowNode['type']) => void;
  onAutoLayout?: () => void;
  selectedNodeId?: string;
  nodeStates?: Record<string, string>;
}

const DOCK_TEMPLATES: {
  type: FlowNode['type'];
  labelKey: TranslationKey;
  icon: React.ComponentType<{ size?: number; strokeWidth?: number }>;
}[] = [
  { type: 'task', labelKey: 'dag.nodeType.task', icon: Box },
  { type: 'branch', labelKey: 'dag.nodeType.branch', icon: GitBranch },
  { type: 'start', labelKey: 'dag.nodeType.start', icon: Play },
  { type: 'end', labelKey: 'dag.nodeType.end', icon: Square },
];

function TidyLayoutIcon() {
  return (
    <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <rect x="5.5" y="1.5" width="5" height="3.5" rx="1.2" stroke="currentColor" strokeWidth="1.4" />
      <rect x="1.5" y="11" width="5" height="3.5" rx="1.2" stroke="currentColor" strokeWidth="1.4" />
      <rect x="9.5" y="11" width="5" height="3.5" rx="1.2" stroke="currentColor" strokeWidth="1.4" />
      <path d="M8 5V8M8 8H4V11M8 8H12V11" stroke="currentColor" strokeWidth="1.3" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

function FitFrameIcon() {
  return (
    <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path
        d="M2.5 5.5V3.5C2.5 2.95 2.95 2.5 3.5 2.5H5.5M10.5 2.5H12.5C13.05 2.5 13.5 2.95 13.5 3.5V5.5M13.5 10.5V12.5C13.5 13.05 13.05 13.5 12.5 13.5H10.5M5.5 13.5H3.5C2.95 13.5 2.5 13.05 2.5 12.5V10.5"
        stroke="currentColor"
        strokeWidth="1.4"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle cx="8" cy="8" r="1.4" fill="currentColor" />
    </svg>
  );
}

function CanvasInstrumentDock({
  isReadOnly,
  onAddNode,
  onAutoLayout,
}: {
  isReadOnly: boolean;
  onAddNode?: (type: FlowNode['type']) => void;
  onAutoLayout?: () => void;
}) {
  const { t } = useI18n();
  const { zoomIn, zoomOut, fitView, zoomTo } = useReactFlow();
  const { zoom } = useViewport();
  const zoomPct = Math.round(zoom * 100);
  const [tidied, setTidied] = useState(false);
  const fitTimerRef = useRef<number | null>(null);
  const badgeTimerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (fitTimerRef.current !== null) window.clearTimeout(fitTimerRef.current);
      if (badgeTimerRef.current !== null) window.clearTimeout(badgeTimerRef.current);
    };
  }, []);

  const handleAutoLayout = useCallback(() => {
    onAutoLayout?.();
    setTidied(true);
    if (fitTimerRef.current !== null) window.clearTimeout(fitTimerRef.current);
    if (badgeTimerRef.current !== null) window.clearTimeout(badgeTimerRef.current);
    fitTimerRef.current = window.setTimeout(() => {
      fitView({ padding: 0.28, maxZoom: 1.05, duration: 280 });
    }, 45);
    badgeTimerRef.current = window.setTimeout(() => {
      setTidied(false);
    }, 900);
  }, [onAutoLayout, fitView]);

  const handleFitView = useCallback(() => {
    fitView({ padding: 0.28, maxZoom: 1.05, duration: 260 });
  }, [fitView]);

  return (
    <Panel position="bottom-center" className="!mb-3.5">
      <div
        className="dag-dock-pill flex items-center gap-1 px-1.5 py-1 rounded-full"
        style={{
          boxShadow: 'var(--shadow-lg)',
        }}
      >
        {!isReadOnly && onAddNode && (
          <>
            <div className="flex items-center gap-0.5">
              {DOCK_TEMPLATES.map((tpl) => {
                const Icon = tpl.icon;
                return (
                  <button
                    key={tpl.type}
                    type="button"
                    onClick={() => onAddNode(tpl.type)}
                    className="inline-flex items-center gap-1.5 h-8 px-2.5 rounded-full text-xs font-medium transition-colors cursor-pointer"
                    style={{ color: 'var(--text-primary)' }}
                    onMouseEnter={(e) => {
                      e.currentTarget.style.background = 'var(--bg-hover)';
                    }}
                    onMouseLeave={(e) => {
                      e.currentTarget.style.background = 'transparent';
                    }}
                    title={`${t('editor.addNode')}: ${t(tpl.labelKey)}`}
                  >
                    <Icon size={13} strokeWidth={1.9} />
                    <span>{t(tpl.labelKey)}</span>
                  </button>
                );
              })}
            </div>

            <div className="w-px h-4 mx-1" style={{ background: 'var(--border-default)' }} />
          </>
        )}

        <div className="flex items-center gap-0.5">
          {!isReadOnly && onAutoLayout && (
            <button
              type="button"
              onClick={handleAutoLayout}
              className="inline-flex items-center gap-1.5 h-8 px-2.5 rounded-full text-xs font-medium transition-colors cursor-pointer"
              style={{ color: tidied ? 'var(--success)' : 'var(--text-primary)' }}
              onMouseEnter={(e) => {
                e.currentTarget.style.background = 'var(--bg-hover)';
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.background = 'transparent';
              }}
              title={t('dag.dock.autoLayout')}
            >
              {tidied ? <Check size={13} strokeWidth={2.2} /> : <TidyLayoutIcon />}
              <span>{t('dag.dock.autoLayoutShort')}</span>
            </button>
          )}

          <button
            type="button"
            onClick={handleFitView}
            className="inline-flex items-center gap-1.5 h-8 px-2.5 rounded-full text-xs font-medium transition-colors cursor-pointer"
            style={{ color: 'var(--text-primary)' }}
            onMouseEnter={(e) => {
              e.currentTarget.style.background = 'var(--bg-hover)';
            }}
            onMouseLeave={(e) => {
              e.currentTarget.style.background = 'transparent';
            }}
            title={t('dag.dock.fitView')}
          >
            <FitFrameIcon />
            <span>{t('dag.dock.fitViewShort')}</span>
          </button>

          <div className="w-px h-4 mx-1" style={{ background: 'var(--border-default)' }} />

          <button
            type="button"
            onClick={() => zoomOut({ duration: 160 })}
            className="icon-btn w-7 h-7 !rounded-full"
            title={t('dag.dock.zoomOut')}
          >
            <Minus size={13} strokeWidth={2} />
          </button>

          <button
            type="button"
            onClick={() => zoomTo(1, { duration: 180 })}
            className="h-7 px-1.5 rounded-full text-[11px] font-mono tabular-nums transition-colors cursor-pointer min-w-[44px] text-center"
            style={{ color: 'var(--text-secondary)' }}
            onMouseEnter={(e) => {
              e.currentTarget.style.background = 'var(--bg-hover)';
              e.currentTarget.style.color = 'var(--text-primary)';
            }}
            onMouseLeave={(e) => {
              e.currentTarget.style.background = 'transparent';
              e.currentTarget.style.color = 'var(--text-secondary)';
            }}
            title={t('dag.dock.resetZoom')}
          >
            {zoomPct}%
          </button>

          <button
            type="button"
            onClick={() => zoomIn({ duration: 160 })}
            className="icon-btn w-7 h-7 !rounded-full"
            title={t('dag.dock.zoomIn')}
          >
            <Plus size={13} strokeWidth={2} />
          </button>
        </div>
      </div>
    </Panel>
  );
}

export default function DAGViewer({
  nodes,
  edges,
  mode = 'editor',
  onNodesChange,
  onEdgesChange,
  onConnect: externalOnConnect,
  onNodeClick,
  onPaneClick,
  onAddNode,
  onAutoLayout,
  selectedNodeId,
}: DAGViewerProps) {
  const isReadOnly = mode === 'preview';
  const [hoveredNodeId, setHoveredNodeId] = useState<string | null>(null);

  const focusNodeId = hoveredNodeId || selectedNodeId || null;

  const nodesWithState = useMemo(
    () =>
      nodes.map((n) => ({
        ...n,
        data: {
          ...n.data,
          selected: n.id === selectedNodeId,
        },
      })),
    [nodes, selectedNodeId],
  );

  const edgesWithState = useMemo(
    () =>
      edges.map((e) => {
        const isConnected = Boolean(
          focusNodeId && (e.source === focusNodeId || e.target === focusNodeId),
        );
        return {
          ...e,
          zIndex: isConnected ? 10 : 0,
          data: {
            ...e.data,
            highlighted: isConnected,
            dimmed: Boolean(focusNodeId && !isConnected),
          },
        };
      }),
    [edges, focusNodeId],
  );

  const handleConnect = useCallback(
    (params: Connection) => {
      if (isReadOnly) return;
      externalOnConnect?.(params);
    },
    [isReadOnly, externalOnConnect],
  );

  const miniMapNodeColor = useCallback(
    (n: Node) => {
      if (n.id === selectedNodeId) return 'var(--accent-primary)';
      const data = n.data as { nodeType?: string } | undefined;
      if (data?.nodeType === 'start' || data?.nodeType === 'end') {
        return 'var(--minimap-terminal)';
      }
      return 'var(--minimap-node)';
    },
    [selectedNodeId],
  );

  const handleNodeClick = useCallback(
    (_: React.MouseEvent, node: Node) => {
      onNodeClick?.(node.id);
    },
    [onNodeClick],
  );

  const handleNodeMouseEnter = useCallback((_: React.MouseEvent, node: Node) => {
    setHoveredNodeId(node.id);
  }, []);

  const handleNodeMouseLeave = useCallback(() => {
    setHoveredNodeId(null);
  }, []);

  return (
    <div className="dag-canvas-shell">
      <ReactFlow
        nodes={nodesWithState}
        edges={edgesWithState}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onNodesChange={isReadOnly ? undefined : onNodesChange}
        onEdgesChange={isReadOnly ? undefined : onEdgesChange}
        onConnect={handleConnect}
        onNodeClick={isReadOnly ? undefined : handleNodeClick}
        onNodeMouseEnter={handleNodeMouseEnter}
        onNodeMouseLeave={handleNodeMouseLeave}
        onPaneClick={isReadOnly ? undefined : onPaneClick}
        nodesDraggable={!isReadOnly}
        nodesConnectable={!isReadOnly}
        elementsSelectable={!isReadOnly}
        fitView
        fitViewOptions={{ padding: 0.28, maxZoom: 1.08 }}
        minZoom={0.25}
        maxZoom={2}
        proOptions={{ hideAttribution: true }}
        style={{ background: 'transparent' }}
      >
        <Background
          variant={BackgroundVariant.Dots}
          color="var(--canvas-grid)"
          gap={20}
          size={1.25}
        />

        <MiniMap
          position="bottom-left"
          nodeColor={miniMapNodeColor}
          nodeBorderRadius={4}
          maskColor="var(--minimap-mask)"
          className="!m-4 !rounded-[12px]"
          style={{
            width: 148,
            height: 94,
            background: 'var(--minimap-bg)',
            border: '1px solid var(--control-border)',
          }}
        />

        <CanvasInstrumentDock
          isReadOnly={isReadOnly}
          onAddNode={onAddNode}
          onAutoLayout={onAutoLayout}
        />
      </ReactFlow>
    </div>
  );
}
