import { useCallback, useEffect, useMemo, useState } from 'react';
import { toast } from '../store/toastStore';
import { useParams, useNavigate } from 'react-router-dom';
import {
  useNodesState,
  useEdgesState,
  type Connection,
  type Node,
  type Edge,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import {
  ArrowLeft,
  Save,
  Play,
  Download,
  Plus,
  Trash2,
  X,
  Copy,
  Check,
  ChevronDown,
} from 'lucide-react';
import { DAGViewer } from '../components/dag';
import NodeBadgeIcon from '../components/dag/nodes/NodeBadgeIcon';
import { useFlowStore, useExecutionStore } from '../store';
import { useAuthStore } from '../store/authStore';
import { useI18n, type TranslationKey } from '../i18n';
import { getProtocolFieldDescription, getProtocolFieldLabel } from '../i18n/protocol';
import { flowApi, protocolApi, envVarApi, ApiError, type GroupEnvVar } from '../api/client';
import type { FlowNode as FlowNodeType, Protocol, ConfigField, NodeInput } from '../types';
import {
  flowNodesToReactFlow,
  flowEdgesToReactFlow,
  reactFlowToFlowNodes,
  reactFlowToFlowEdges,
  parseNodesJSON,
  parseEdgesJSON,
  exportFlowToJSON,
} from '../utils/flowSerializer';
import { autoLayout } from '../utils/dagLayout';
import Button from '../components/ui/Button';
import Modal from '../components/ui/Modal';
import Input, { TextArea } from '../components/ui/Input';

let nodeCounter = 0;

export default function FlowEditorPage() {
  const { id } = useParams<{ id: string }>();
  const navigate = useNavigate();
  const { t } = useI18n();
  const { currentFlow, loadFlow } = useFlowStore();
  const { runFlow } = useExecutionStore();
  const [saving, setSaving] = useState(false);
  const [running, setRunning] = useState(false);
  const [showRunModal, setShowRunModal] = useState(false);
  const [runNodeInputs, setRunNodeInputs] = useState<Record<string, string>>({});
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [protocols, setProtocols] = useState<Protocol[]>([]);

  useEffect(() => {
    if (id) {
      loadFlow(id).catch((e) => {
        const msg = e instanceof ApiError ? e.message : 'Failed to load flow';
        toast.error(msg);
      });
    }
  }, [id, loadFlow]);

  useEffect(() => {
    protocolApi.list().then(setProtocols).catch(() => {});
  }, []);

  useEffect(() => {
    if (!currentFlow) return;
    const flowNodes = parseNodesJSON(currentFlow.nodes_json);
    const flowEdges = parseEdgesJSON(currentFlow.edges_json);
    const hasPosition = flowNodes.some((n) => n.position && (n.position.x !== 0 || n.position.y !== 0));
    const laid = hasPosition ? flowNodes : autoLayout(flowNodes, flowEdges);
    setNodes(flowNodesToReactFlow(laid));
    setEdges(flowEdgesToReactFlow(flowEdges));
  }, [currentFlow, setNodes, setEdges]);

  const selectedNode = useMemo(
    () => nodes.find((n) => n.id === selectedNodeId) || null,
    [nodes, selectedNodeId],
  );

  const selectedProtocolSchema = useMemo(() => {
    if (!selectedNode) return null;
    const proto = (selectedNode.data as Record<string, unknown>)?.protocol as string;
    if (!proto) return null;
    return protocols.find((p) => p.name === proto) || null;
  }, [selectedNode, protocols]);

  const onConnect = useCallback(
    (params: Connection) => {
      const newEdge: Edge = {
        id: `e-${params.source}-${params.target}`,
        source: params.source || '',
        target: params.target || '',
        type: 'control',
        data: { edgeType: 'control' },
      };
      setEdges((prev) => [...prev, newEdge]);
    },
    [setEdges],
  );

  const handleNodeClick = useCallback((nodeId: string) => {
    setSelectedNodeId(nodeId);
  }, []);

  const handlePaneClick = useCallback(() => {
    setSelectedNodeId(null);
  }, []);

  const addNode = useCallback(
    (type: FlowNodeType['type']) => {
      nodeCounter++;
      const defaultProtocol = type === 'task' ? (protocols[0]?.name || 'http') : '';
      const prefixKey: TranslationKey =
        type === 'task'
          ? 'dag.nodeType.task'
          : type === 'branch'
            ? 'dag.nodeType.branch'
            : type === 'start'
              ? 'dag.nodeType.start'
              : 'dag.nodeType.end';
      const newNode: Node = {
        id: `${type}_${Date.now()}`,
        type,
        position: { x: 260 + nodeCounter * 32, y: 140 + nodeCounter * 76 },
        data: {
          label: `${t(prefixKey)} ${nodeCounter}`,
          nodeType: type,
          protocol: defaultProtocol,
          config: {},
          state: 'pending',
        },
      };
      setNodes((prev) => [...prev, newNode]);
      setSelectedNodeId(newNode.id);
    },
    [setNodes, protocols, t],
  );

  const handleAutoLayout = useCallback(() => {
    const laid = autoLayout(reactFlowToFlowNodes(nodes), reactFlowToFlowEdges(edges));
    const posById = new Map(laid.map((n) => [n.id, n.position]));
    setNodes((prev) =>
      prev.map((n) => {
        const pos = posById.get(n.id);
        return pos ? { ...n, position: pos } : n;
      }),
    );
  }, [nodes, edges, setNodes]);

  const updateNodeProp = useCallback(
    (field: string, value: unknown) => {
      if (!selectedNodeId) return;
      setNodes((prev) =>
        prev.map((n) => {
          if (n.id !== selectedNodeId) return n;
          const data = { ...n.data } as Record<string, unknown>;
          if (field === 'label') {
            data.label = value;
          } else if (field === 'progressWeight') {
            const num = Number(value);
            if (value === '' || value === undefined || value === null || !Number.isFinite(num) || num <= 0) {
              delete data.progressWeight;
            } else {
              data.progressWeight = Math.min(100, num);
            }
          } else if (field === 'protocol') {
            data.protocol = value;
            data.config = {};
          } else if (field.startsWith('config.')) {
            const key = field.slice(7);
            const config = { ...((data.config as Record<string, unknown>) || {}) };
            if (value === '' || value === undefined || value === null) {
              delete config[key];
            } else {
              config[key] = value;
            }
            if (key === 'execMode' && value !== 'async') {
              delete config.taskTimeout;
              delete config.heartbeatTimeout;
            }
            data.config = config;
          }
          return { ...n, data };
        }),
      );
    },
    [selectedNodeId, setNodes],
  );

  const deleteSelectedNode = useCallback(() => {
    if (!selectedNodeId) return;
    setNodes((prev) => prev.filter((n) => n.id !== selectedNodeId));
    setEdges((prev) => prev.filter((e) => e.source !== selectedNodeId && e.target !== selectedNodeId));
    setSelectedNodeId(null);
  }, [selectedNodeId, setNodes, setEdges]);

  const inputNodes = useMemo(() => {
    return nodes.filter((n) => {
      const data = n.data as Record<string, unknown>;
      const nt = data?.nodeType as string;
      return nt === 'task' || nt === 'branch';
    });
  }, [nodes]);

  const handleExportJSON = useCallback(() => {
    if (!currentFlow) return;
    const content = exportFlowToJSON(
      currentFlow.name,
      currentFlow.description || '',
      reactFlowToFlowNodes(nodes),
      reactFlowToFlowEdges(edges),
    );
    const blob = new Blob([content], { type: 'application/json;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `${currentFlow.name.replace(/[^\w\u4e00-\u9fa5-]+/g, '_') || currentFlow.id}.json`;
    link.click();
    URL.revokeObjectURL(url);
    toast.success(t('editor.toast.exported'));
  }, [currentFlow, nodes, edges, t]);

  const handleSave = useCallback(async () => {
    if (!currentFlow) return;
    setSaving(true);
    try {
      const updatedNodes = reactFlowToFlowNodes(nodes);
      const updatedEdges = reactFlowToFlowEdges(edges);
      await flowApi.update({
        id: currentFlow.id,
        nodes: updatedNodes,
        edges: updatedEdges,
      });
      loadFlow(currentFlow.id);
      toast.success(t('editor.toast.saved'));
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('editor.toast.saveFailed');
      toast.error(msg);
    } finally {
      setSaving(false);
    }
  }, [currentFlow, nodes, edges, loadFlow, t]);

  const handleRun = useCallback(async () => {
    if (!currentFlow) return;
    setRunning(true);
    try {
      const inputs: NodeInput[] = Object.entries(runNodeInputs)
        .filter(([, v]) => v.trim() !== '')
        .map(([nodeName, input]) => ({ node_name: nodeName, input }));
      await runFlow(currentFlow.id, inputs.length > 0 ? inputs : undefined);
      setShowRunModal(false);
      setRunNodeInputs({});
      navigate('/executions');
    } finally {
      setRunning(false);
    }
  }, [currentFlow, runNodeInputs, runFlow, navigate]);

  if (!currentFlow) {
    return (
      <div className="flex items-center justify-center h-full" style={{ color: 'var(--text-muted)' }}>
        <div className="animate-spin w-6 h-6 border-2 border-current border-t-transparent rounded-full mr-3" />
        {t('common.loading')}
      </div>
    );
  }

  return (
    <div className="h-full flex flex-col">
      {/* Top Bar */}
      <div
        className="flex items-center justify-between px-4 h-12 flex-shrink-0"
        style={{
          background: 'var(--bg-secondary)',
          borderBottom: '1px solid var(--border-subtle)',
        }}
      >
        <div className="flex items-center gap-2.5 min-w-0">
          <button
            type="button"
            onClick={() => navigate('/flows')}
            className="icon-btn px-2 py-1 gap-1.5 text-xs font-medium"
          >
            <ArrowLeft size={14} />
            {t('editor.back')}
          </button>
          <div className="w-px h-4" style={{ background: 'var(--border-subtle)' }} />
          <h2
            className="text-sm font-semibold tracking-[-0.015em] truncate"
            style={{ color: 'var(--text-primary)' }}
          >
            {currentFlow.name}
          </h2>
          <span
            className="px-1.5 py-0.5 text-[11px] font-mono tabular-nums rounded-[var(--radius-sm)]"
            style={{
              background: 'var(--bg-tertiary)',
              color: 'var(--text-secondary)',
            }}
          >
            v{currentFlow.version}
          </span>
          <span
            className="hidden sm:inline text-xs tabular-nums"
            style={{ color: 'var(--text-muted)' }}
          >
            {t('editor.stats', { nodes: nodes.length, edges: edges.length })}
          </span>
        </div>

        <div className="flex items-center gap-2">
          <Button variant="ghost" size="sm" onClick={handleExportJSON}>
            <Download size={14} /> {t('editor.exportJson')}
          </Button>
          <Button
            variant="secondary"
            size="sm"
            onClick={() => {
              setRunNodeInputs({});
              setShowRunModal(true);
            }}
          >
            <Play size={13} /> {t('editor.run')}
          </Button>
          <Button size="sm" onClick={handleSave} loading={saving}>
            <Save size={13} /> {saving ? t('common.saving') : t('common.save')}
          </Button>
        </div>
      </div>

      {/* Full-bleed Canvas + Floating Inspector */}
      <div className="flex-1 relative overflow-hidden">
        <DAGViewer
          nodes={nodes}
          edges={edges}
          mode="editor"
          onNodesChange={onNodesChange}
          onEdgesChange={onEdgesChange}
          onConnect={onConnect}
          onNodeClick={handleNodeClick}
          onPaneClick={handlePaneClick}
          onAddNode={addNode}
          onAutoLayout={handleAutoLayout}
          selectedNodeId={selectedNodeId || undefined}
        />

        {selectedNode && (
          <NodePropsPanel
            node={selectedNode}
            protocols={protocols}
            protocolSchema={selectedProtocolSchema}
            onUpdate={updateNodeProp}
            onDelete={deleteSelectedNode}
            onClose={() => setSelectedNodeId(null)}
          />
        )}
      </div>

      {/* Run Modal */}
      <Modal
        open={showRunModal}
        onClose={() => {
          setShowRunModal(false);
          setRunNodeInputs({});
        }}
        title={t('editor.runModal.title')}
        width={520}
        footer={
          <>
            <Button
              variant="secondary"
              onClick={() => {
                setShowRunModal(false);
                setRunNodeInputs({});
              }}
            >
              {t('common.cancel')}
            </Button>
            <Button onClick={handleRun} loading={running}>
              <Play size={14} /> {running ? t('executions.running') : t('editor.runModal.confirm')}
            </Button>
          </>
        }
      >
        {inputNodes.length === 0 ? (
          <div className="text-center py-8" style={{ color: 'var(--text-muted)' }}>
            {t('editor.runModal.noInputNodes')}
          </div>
        ) : (
          <div className="space-y-4">
            {inputNodes.map((n) => {
              const data = n.data as Record<string, unknown>;
              const name = (data.label as string) || n.id;
              const protocol = (data.protocol as string) || '';
              const isAsync = (data.config as Record<string, unknown> | undefined)?.execMode === 'async';
              const meta = [protocol, isAsync ? 'async' : ''].filter(Boolean).join(' · ');
              return (
                <TextArea
                  key={n.id}
                  label={`${name}${meta ? ` (${meta})` : ''}`}
                  value={runNodeInputs[name] || ''}
                  onChange={(e) => setRunNodeInputs((prev) => ({ ...prev, [name]: e.target.value }))}
                  rows={2}
                  placeholder={t('editor.runModal.jsonPlaceholder')}
                />
              );
            })}
          </div>
        )}
      </Modal>
    </div>
  );
}

// ===== Floating Node Inspector =====

const EXECUTION_FIELD_NAMES = new Set([
  'execMode',
  'timeout',
  'retry',
  'retryInterval',
  'taskTimeout',
  'heartbeatTimeout',
  'uncancellable',
  'allowHttp',
]);

const SILENT_DESC_FIELDS = new Set([
  'url',
  'method',
  'funcName',
  'address',
  'service',
  'timeout',
  'retry',
  'retryInterval',
  'execMode',
  'taskTimeout',
  'heartbeatTimeout',
]);

interface NodePropsPanelProps {
  node: Node;
  protocols: Protocol[];
  protocolSchema: Protocol | null;
  onUpdate: (field: string, value: unknown) => void;
  onDelete: () => void;
  onClose: () => void;
}

function NodePropsPanel({
  node,
  protocols,
  protocolSchema,
  onUpdate,
  onDelete,
  onClose,
}: NodePropsPanelProps) {
  const { locale, t } = useI18n();
  const [copiedId, setCopiedId] = useState(false);

  const data = node.data as Record<string, unknown>;
  const nodeType = (data.nodeType as string) || 'task';
  const protocol = (data.protocol as string) || '';
  const config = (data.config as Record<string, unknown>) || {};
  const isEditable = nodeType === 'task' || nodeType === 'branch';

  const badgeKind =
    nodeType === 'start' || nodeType === 'end' || nodeType === 'branch'
      ? nodeType
      : protocol || 'default';

  const handleCopyId = () => {
    navigator.clipboard?.writeText(node.id).then(() => {
      setCopiedId(true);
      setTimeout(() => setCopiedId(false), 1400);
    }).catch(() => {});
  };

  const allSchemaFields = useMemo(() => {
    if (!protocolSchema?.config_schema?.fields) return [];
    return protocolSchema.config_schema.fields.filter((field: ConfigField) => {
      if (field.name === 'taskTimeout' || field.name === 'heartbeatTimeout') {
        return config.execMode === 'async';
      }
      return true;
    });
  }, [protocolSchema, config.execMode]);

  const primaryFields = useMemo(
    () => allSchemaFields.filter((f) => !EXECUTION_FIELD_NAMES.has(f.name)),
    [allSchemaFields],
  );
  const executionFields = useMemo(
    () => allSchemaFields.filter((f) => EXECUTION_FIELD_NAMES.has(f.name)),
    [allSchemaFields],
  );

  // Pair HTTP method + url into a single compact request bar when both exist.
  const httpMethodField =
    protocol === 'http' ? primaryFields.find((f) => f.name === 'method') : undefined;
  const httpUrlField =
    protocol === 'http' ? primaryFields.find((f) => f.name === 'url') : undefined;
  const remainingPrimaryFields = useMemo(() => {
    if (httpMethodField && httpUrlField) {
      return primaryFields.filter((f) => f.name !== 'method' && f.name !== 'url');
    }
    return primaryFields;
  }, [primaryFields, httpMethodField, httpUrlField]);

  const execModeField = executionFields.find((f) => f.name === 'execMode');
  const coreMetricFields = executionFields.filter(
    (f) => f.name === 'timeout' || f.name === 'retry' || f.name === 'retryInterval',
  );
  const asyncMetricFields = executionFields.filter(
    (f) => f.name === 'taskTimeout' || f.name === 'heartbeatTimeout',
  );
  const booleanFields = executionFields.filter((f) => f.type === 'boolean');

  return (
    <div
      className="dag-inspector-sheet animate-scale-in absolute top-3 right-3 bottom-3 w-[328px] z-20 flex flex-col rounded-[14px] overflow-hidden"
      style={{
        boxShadow: 'var(--shadow-lg)',
      }}
    >
      {/* Inspector Header */}
      <div
        className="px-4 py-3 flex items-start justify-between gap-2 flex-shrink-0"
        style={{ borderBottom: '1px solid var(--border-subtle)' }}
      >
        <div className="flex items-start gap-2.5 min-w-0">
          <div className="mt-0.5 flex-shrink-0">
            <NodeBadgeIcon kind={badgeKind} size={32} />
          </div>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5">
              <span
                className="text-[13.5px] font-semibold tracking-[-0.015em] truncate"
                style={{ color: 'var(--text-primary)' }}
              >
                {(data.label as string) || t('editor.props.title')}
              </span>
              <span
                className="text-[10px] font-mono px-1.5 py-[1px] rounded-[4px] flex-shrink-0"
                style={{
                  background: 'var(--bg-tertiary)',
                  color: 'var(--text-secondary)',
                }}
              >
                {nodeType}
              </span>
            </div>
            <button
              type="button"
              onClick={handleCopyId}
              className="mt-0.5 inline-flex items-center gap-1 text-[11px] font-mono transition-colors cursor-pointer max-w-full"
              style={{ color: 'var(--text-muted)' }}
              title={copiedId ? t('editor.props.copiedId') : node.id}
            >
              <span className="truncate">{node.id}</span>
              {copiedId ? (
                <Check size={10} style={{ color: 'var(--success)' }} className="flex-shrink-0" />
              ) : (
                <Copy size={10} className="opacity-60 flex-shrink-0" />
              )}
            </button>
          </div>
        </div>

        <div className="flex items-center gap-0.5 flex-shrink-0">
          <button
            type="button"
            onClick={onDelete}
            className="icon-btn icon-btn-danger w-7 h-7"
            title={t('editor.props.deleteNode')}
          >
            <Trash2 size={14} />
          </button>
          <button
            type="button"
            onClick={onClose}
            className="icon-btn w-7 h-7"
            title={t('common.closeModal')}
          >
            <X size={14} />
          </button>
        </div>
      </div>

      {/* Scrollable Inspector Body */}
      <div className="flex-1 overflow-y-auto px-4 py-3.5 space-y-4">
        {/* General Section */}
        <div className="space-y-3">
          <Input
            label={t('editor.props.name')}
            type="text"
            value={(data.label as string) || ''}
            onChange={(e) => onUpdate('label', e.target.value)}
          />

          {isEditable && (
            <div className="grid grid-cols-12 gap-2.5">
              <div className="col-span-7 flex flex-col gap-1.5">
                <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
                  {t('editor.props.protocol')}
                </label>
                <div className="relative">
                  <select
                    value={protocol}
                    onChange={(e) => onUpdate('protocol', e.target.value)}
                    className="w-full h-9 pl-2.5 pr-7 text-[13px] rounded-[var(--radius-md)] border appearance-none outline-none transition-colors cursor-pointer"
                    style={{
                      background: 'var(--bg-input)',
                      borderColor: 'var(--border-default)',
                      color: 'var(--text-primary)',
                    }}
                  >
                    <option value="">{t('editor.props.selectProtocol')}</option>
                    {protocols.map((p) => (
                      <option key={p.name} value={p.name}>
                        {p.display_name || p.name}
                      </option>
                    ))}
                  </select>
                  <ChevronDown
                    size={13}
                    className="pointer-events-none absolute right-2.5 top-1/2 -translate-y-1/2"
                    style={{ color: 'var(--text-muted)' }}
                  />
                </div>
              </div>

              <div className="col-span-5 flex flex-col gap-1.5">
                <label className="text-[11px] font-medium truncate" style={{ color: 'var(--text-muted)' }}>
                  {t('editor.props.progressWeight')}
                </label>
                <div className="relative">
                  <input
                    type="number"
                    min={0}
                    max={100}
                    placeholder="auto"
                    value={data.progressWeight === undefined ? '' : String(data.progressWeight)}
                    onChange={(e) => onUpdate('progressWeight', e.target.value)}
                    className="w-full h-9 pl-2.5 pr-6 text-[13px] font-mono tabular-nums rounded-[var(--radius-md)] border outline-none transition-colors"
                    style={{
                      background: 'var(--bg-input)',
                      borderColor: 'var(--border-default)',
                      color: 'var(--text-primary)',
                    }}
                  />
                  <span
                    className="pointer-events-none absolute right-2.5 top-1/2 -translate-y-1/2 text-[11px] font-mono"
                    style={{ color: 'var(--text-muted)' }}
                  >
                    %
                  </span>
                </div>
              </div>
            </div>
          )}
        </div>

        {/* Primary Protocol Parameters */}
        {isEditable && protocolSchema && primaryFields.length > 0 && (
          <div className="pt-3.5 space-y-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
            <div className="text-[11px] font-semibold" style={{ color: 'var(--text-secondary)' }}>
              {t('editor.props.configParams')}
            </div>

            {httpMethodField && httpUrlField && (
              <div className="flex flex-col gap-1.5">
                <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
                  {getProtocolFieldLabel(locale, protocol, httpUrlField.name, httpUrlField.label)}
                </label>
                <div
                  className="flex items-center rounded-[var(--radius-md)] border overflow-hidden focus-within:border-[var(--accent-primary)] transition-colors"
                  style={{
                    background: 'var(--bg-input)',
                    borderColor: 'var(--border-default)',
                  }}
                >
                  <div className="relative flex-shrink-0" style={{ borderRight: '1px solid var(--border-subtle)' }}>
                    <select
                      value={
                        config.method !== undefined && config.method !== null
                          ? String(config.method)
                          : httpMethodField.default_value ?? httpMethodField.default ?? 'POST'
                      }
                      onChange={(e) => onUpdate('config.method', e.target.value)}
                      className="h-9 pl-2.5 pr-6 text-[11.5px] font-mono font-semibold appearance-none outline-none bg-transparent cursor-pointer"
                      style={{ color: 'var(--proto-http)' }}
                    >
                      {(httpMethodField.options || ['GET', 'POST', 'PUT', 'DELETE']).map((opt) => (
                        <option key={opt} value={opt}>
                          {opt}
                        </option>
                      ))}
                    </select>
                    <ChevronDown
                      size={11}
                      className="pointer-events-none absolute right-1.5 top-1/2 -translate-y-1/2"
                      style={{ color: 'var(--text-muted)' }}
                    />
                  </div>
                  <input
                    type="text"
                    value={config.url !== undefined && config.url !== null ? String(config.url) : ''}
                    onChange={(e) => onUpdate('config.url', e.target.value)}
                    placeholder="https://api.example.com/hook"
                    className="flex-1 min-w-0 h-9 px-2.5 text-xs font-mono bg-transparent outline-none"
                    style={{ color: 'var(--text-primary)' }}
                  />
                </div>
              </div>
            )}

            {remainingPrimaryFields.map((field: ConfigField) => (
              <ConfigFieldInput
                key={field.name}
                protocolName={protocol}
                field={field}
                value={config[field.name]}
                onChange={(v) => onUpdate(`config.${field.name}`, v)}
              />
            ))}
          </div>
        )}

        {/* Execution & Reliability Section */}
        {isEditable && protocolSchema && executionFields.length > 0 && (
          <div className="pt-3.5 space-y-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
            <div className="text-[11px] font-semibold" style={{ color: 'var(--text-secondary)' }}>
              {t('editor.props.section.execution')}
            </div>

            {execModeField && (
              <div className="flex flex-col gap-1.5">
                <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
                  {getProtocolFieldLabel(locale, protocol, execModeField.name, execModeField.label)}
                </label>
                <div
                  className="grid grid-cols-2 p-0.5 rounded-[var(--radius-md)]"
                  style={{
                    background: 'var(--node-well)',
                    border: '1px solid var(--border-subtle)',
                  }}
                >
                  {(['sync', 'async'] as const).map((mode) => {
                    const currentMode = (config.execMode as string) || execModeField.default_value || execModeField.default || 'sync';
                    const active = currentMode === mode;
                    return (
                      <button
                        key={mode}
                        type="button"
                        onClick={() => onUpdate('config.execMode', mode)}
                        className="h-7 rounded-[5px] text-xs font-medium transition-all cursor-pointer"
                        style={{
                          background: active ? 'var(--bg-secondary)' : 'transparent',
                          color: active ? 'var(--text-primary)' : 'var(--text-muted)',
                          border: active ? '1px solid var(--border-subtle)' : '1px solid transparent',
                          boxShadow: active ? 'var(--shadow-sm)' : 'none',
                        }}
                      >
                        {mode === 'sync' ? t('editor.props.mode.sync') : t('editor.props.mode.async')}
                      </button>
                    );
                  })}
                </div>
              </div>
            )}

            {coreMetricFields.length > 0 && (
              <div className={`grid gap-2 ${coreMetricFields.length === 3 ? 'grid-cols-3' : 'grid-cols-2'}`}>
                {coreMetricFields.map((field) => (
                  <CompactMetricInput
                    key={field.name}
                    protocolName={protocol}
                    field={field}
                    value={config[field.name]}
                    unit={field.name === 'retry' ? '×' : 's'}
                    onChange={(v) => onUpdate(`config.${field.name}`, v)}
                  />
                ))}
              </div>
            )}

            {asyncMetricFields.length > 0 && (
              <div className="grid grid-cols-2 gap-2">
                {asyncMetricFields.map((field) => (
                  <CompactMetricInput
                    key={field.name}
                    protocolName={protocol}
                    field={field}
                    value={config[field.name]}
                    unit="s"
                    onChange={(v) => onUpdate(`config.${field.name}`, v)}
                  />
                ))}
              </div>
            )}

            {booleanFields.map((field) => (
              <ToggleFieldRow
                key={field.name}
                protocolName={protocol}
                field={field}
                value={config[field.name]}
                onChange={(v) => onUpdate(`config.${field.name}`, v)}
              />
            ))}
          </div>
        )}

        {/* Manual config fallback when schema is absent */}
        {isEditable && protocol && !protocolSchema && (
          <div className="pt-3.5 space-y-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
            <div className="text-[11px] font-semibold" style={{ color: 'var(--text-secondary)' }}>
              {t('editor.props.configParams')}
            </div>
            {Object.entries(config).map(([k, v]) => (
              <Input
                key={k}
                label={k}
                type="text"
                value={String(v ?? '')}
                onChange={(e) => onUpdate(`config.${k}`, e.target.value)}
              />
            ))}
            <button
              type="button"
              onClick={() => {
                const key = prompt(t('editor.props.paramPrompt'));
                if (key) onUpdate(`config.${key}`, '');
              }}
              className="flex items-center gap-1 text-xs font-medium px-2 py-1.5 rounded-[var(--radius-sm)] transition-colors cursor-pointer"
              style={{ color: 'var(--accent-primary)' }}
              onMouseEnter={(e) => {
                e.currentTarget.style.background = 'var(--accent-subtle)';
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.background = '';
              }}
            >
              <Plus size={12} /> {t('editor.props.addParam')}
            </button>
          </div>
        )}
      </div>
    </div>
  );
}

function CompactMetricInput({
  protocolName,
  field,
  value,
  unit,
  onChange,
}: {
  protocolName: string;
  field: ConfigField;
  value: unknown;
  unit: string;
  onChange: (v: unknown) => void;
}) {
  const { locale } = useI18n();
  const rawLabel = getProtocolFieldLabel(locale, protocolName, field.name, field.label);
  const shortLabel = rawLabel.replace(/\s*\([^)]*\)\s*/g, '').trim();
  const defaultVal = field.default_value ?? field.default ?? '';

  return (
    <div className="flex flex-col gap-1">
      <label
        className="text-[10.5px] font-medium truncate"
        style={{ color: 'var(--text-muted)' }}
        title={rawLabel}
      >
        {shortLabel}
      </label>
      <div className="relative">
        <input
          type="number"
          value={value !== undefined && value !== null ? String(value) : ''}
          placeholder={defaultVal || '0'}
          onChange={(e) => onChange(e.target.value === '' ? '' : Number(e.target.value))}
          className="w-full h-8 pl-2 pr-5 text-xs font-mono tabular-nums rounded-[var(--radius-md)] border outline-none transition-colors focus:border-[var(--accent-primary)]"
          style={{
            background: 'var(--bg-input)',
            borderColor: 'var(--border-default)',
            color: 'var(--text-primary)',
          }}
        />
        <span
          className="pointer-events-none absolute right-2 top-1/2 -translate-y-1/2 text-[10px] font-mono"
          style={{ color: 'var(--text-muted)' }}
        >
          {unit}
        </span>
      </div>
    </div>
  );
}

function ToggleFieldRow({
  protocolName,
  field,
  value,
  onChange,
}: {
  protocolName: string;
  field: ConfigField;
  value: unknown;
  onChange: (v: unknown) => void;
}) {
  const { locale } = useI18n();
  const label = getProtocolFieldLabel(locale, protocolName, field.name, field.label);
  const desc = getProtocolFieldDescription(locale, protocolName, field.name, field.description);
  const defaultVal = field.default_value ?? field.default ?? '';
  const strValue = value !== undefined && value !== null ? String(value) : defaultVal;
  const checked = strValue === 'true' || strValue === '1';

  return (
    <div className="flex items-center justify-between gap-3 py-1" title={desc}>
      <span className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
        {label}
      </span>
      <button
        type="button"
        role="switch"
        aria-checked={checked}
        onClick={() => onChange(checked ? 'false' : 'true')}
        className="relative inline-flex h-5 w-9 flex-shrink-0 items-center rounded-full transition-colors cursor-pointer"
        style={{
          background: checked ? 'var(--accent-primary)' : 'var(--border-default)',
        }}
      >
        <span
          className="inline-block h-3.5 w-3.5 rounded-full transition-transform"
          style={{
            background: '#ffffff',
            transform: checked ? 'translateX(19px)' : 'translateX(3px)',
            boxShadow: '0 1px 2px rgba(0,0,0,0.2)',
          }}
        />
      </button>
    </div>
  );
}

// ===== Config Field Input =====
function ConfigFieldInput({
  protocolName,
  field,
  value,
  onChange,
}: {
  protocolName: string;
  field: ConfigField;
  value: unknown;
  onChange: (v: unknown) => void;
}) {
  const { locale } = useI18n();
  const fieldLabel = getProtocolFieldLabel(locale, protocolName, field.name, field.label);
  const fieldDesc = getProtocolFieldDescription(locale, protocolName, field.name, field.description);
  const showHint = Boolean(fieldDesc && !SILENT_DESC_FIELDS.has(field.name));
  const defaultVal = field.default_value ?? field.default ?? '';
  const strValue = value !== undefined && value !== null ? String(value) : defaultVal;
  const activeGroupID = useAuthStore((s) => s.activeGroupID);
  const [groupEnvVars, setGroupEnvVars] = useState<GroupEnvVar[]>([]);

  useEffect(() => {
    if (field.name !== 'envKeys') return;
    let active = true;
    envVarApi
      .list({ group_id: activeGroupID || undefined })
      .then((items) => {
        if (active) setGroupEnvVars(items);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [field.name, activeGroupID]);

  if (field.name === 'envKeys') {
    const selectedKeys = strValue
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
    const toggleKey = (key: string) => {
      const next = selectedKeys.includes(key)
        ? selectedKeys.filter((k) => k !== key)
        : [...selectedKeys, key];
      onChange(next.join(','));
    };
    return (
      <div className="space-y-2">
        <Input
          label={fieldLabel}
          type="text"
          value={value !== undefined && value !== null ? String(value) : ''}
          onChange={(e) => onChange(e.target.value)}
          placeholder="API_KEY,WEBHOOK_URL"
          hint={showHint ? fieldDesc : undefined}
        />
        {groupEnvVars.length > 0 && (
          <div className="flex flex-wrap gap-1.5">
            {groupEnvVars.map((item) => {
              const active = selectedKeys.includes(item.key);
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => toggleKey(item.key)}
                  className="px-2 py-0.5 text-[11px] font-mono rounded-[var(--radius-sm)] border transition-colors cursor-pointer"
                  style={{
                    background: active ? 'var(--accent-subtle)' : 'var(--bg-input)',
                    borderColor: active ? 'var(--accent-primary)' : 'var(--border-default)',
                    color: active ? 'var(--accent-primary)' : 'var(--text-secondary)',
                  }}
                  title={item.description || item.key}
                >
                  {active ? '✓ ' : '+ '}
                  {item.key}
                </button>
              );
            })}
          </div>
        )}
      </div>
    );
  }

  if (field.type === 'textarea') {
    return (
      <TextArea
        label={fieldLabel}
        value={strValue}
        onChange={(e) => onChange(e.target.value)}
        rows={field.name === 'code' ? 8 : 3}
        className="font-mono text-xs"
        placeholder={fieldDesc}
      />
    );
  }

  if (field.type === 'select' && field.options?.length) {
    return (
      <div className="flex flex-col gap-1.5">
        <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
          {fieldLabel} {field.required && <span style={{ color: 'var(--danger)' }}>*</span>}
        </label>
        <div className="relative">
          <select
            value={strValue}
            onChange={(e) => onChange(e.target.value)}
            className="w-full h-9 pl-2.5 pr-7 text-[13px] rounded-[var(--radius-md)] border appearance-none outline-none transition-colors cursor-pointer"
            style={{
              background: 'var(--bg-input)',
              borderColor: 'var(--border-default)',
              color: 'var(--text-primary)',
            }}
          >
            {!defaultVal && <option value="">{locale === 'zh' ? '选择...' : 'Select...'}</option>}
            {field.options.map((opt) => (
              <option key={opt} value={opt}>
                {opt}
              </option>
            ))}
          </select>
          <ChevronDown
            size={13}
            className="pointer-events-none absolute right-2.5 top-1/2 -translate-y-1/2"
            style={{ color: 'var(--text-muted)' }}
          />
        </div>
      </div>
    );
  }

  return (
    <Input
      label={fieldLabel}
      type={field.type === 'number' ? 'number' : 'text'}
      value={value !== undefined && value !== null ? String(value) : ''}
      onChange={(e) => {
        if (field.type === 'number') {
          onChange(e.target.value === '' ? '' : Number(e.target.value));
        } else {
          onChange(e.target.value);
        }
      }}
      className={field.name === 'funcName' || field.name === 'address' || field.name === 'service' ? 'font-mono text-xs' : undefined}
      placeholder={defaultVal ? (locale === 'zh' ? `默认 ${defaultVal}` : `Default ${defaultVal}`) : fieldDesc}
      hint={showHint ? fieldDesc : undefined}
    />
  );
}
