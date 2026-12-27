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
import { ArrowLeft, Save, Play, Download, Settings, GitBranch, Circle, Square, Plus } from 'lucide-react';
import { DAGViewer } from '../components/dag';
import { useFlowStore, useExecutionStore } from '../store';
import { useAuthStore } from '../store/authStore';
import { useI18n, type TranslationKey } from '../i18n';
import { getProtocolDescription, getProtocolFieldDescription, getProtocolFieldLabel } from '../i18n/protocol';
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
import Input from '../components/ui/Input';
import { TextArea } from '../components/ui/Input';
import Badge from '../components/ui/Badge';

const NODE_TEMPLATES: { type: FlowNodeType['type']; labelKey: TranslationKey; icon: React.ComponentType<{ size?: number; style?: React.CSSProperties }> }[] = [
  { type: 'task', labelKey: 'editor.nodeTemplate.task', icon: Settings },
  { type: 'branch', labelKey: 'editor.nodeTemplate.branch', icon: GitBranch },
  { type: 'start', labelKey: 'editor.nodeTemplate.start', icon: Circle },
  { type: 'end', labelKey: 'editor.nodeTemplate.end', icon: Square },
];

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
    if (id) loadFlow(id).catch((e) => {
      const msg = e instanceof ApiError ? e.message : 'Failed to load flow';
      toast.error(msg);
    });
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
        position: { x: 250 + nodeCounter * 30, y: 150 + nodeCounter * 80 },
        data: {
          label: `${t(prefixKey)} ${nodeCounter}`,
          nodeType: type,
          protocol: defaultProtocol,
          config: {},
          state: 'pending',
        },
      };
      setNodes((prev) => [...prev, newNode]);
    },
    [setNodes, protocols, t],
  );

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
            const config = { ...(data.config as Record<string, unknown> || {}) };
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
      const t = data?.nodeType as string;
      return t === 'task' || t === 'branch';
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

  if (!currentFlow) return (
    <div className="flex items-center justify-center h-full" style={{ color: 'var(--text-muted)' }}>
      <div className="animate-spin w-6 h-6 border-2 border-current border-t-transparent rounded-full mr-3" />
      {t('common.loading')}
    </div>
  );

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
        <div className="flex items-center gap-3 min-w-0">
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
          <Badge variant="default" className="font-mono tabular-nums">v{currentFlow.version}</Badge>
        </div>
        <div className="flex items-center gap-2">
          <Button
            variant="secondary"
            size="sm"
            onClick={handleExportJSON}
          >
            <Download size={14} /> {t('editor.exportJson')}
          </Button>
          <Button
            variant="secondary"
            size="sm"
            onClick={() => { setRunNodeInputs({}); setShowRunModal(true); }}
          >
            <Play size={14} /> {t('editor.run')}
          </Button>
          <Button
            size="sm"
            onClick={handleSave}
            loading={saving}
          >
            <Save size={14} /> {saving ? t('common.saving') : t('common.save')}
          </Button>
        </div>
      </div>

      <div className="flex-1 flex overflow-hidden">
        {/* Left Panel: Add Nodes */}
        <div
          className="w-52 flex-shrink-0 overflow-y-auto p-3 space-y-1.5"
          style={{ borderRight: '1px solid var(--border-subtle)', background: 'var(--bg-secondary)' }}
        >
          <div className="text-xs font-medium px-2 mb-2" style={{ color: 'var(--text-muted)' }}>
            {t('editor.addNode')}
          </div>
          {NODE_TEMPLATES.map((tpl) => {
            const Icon = tpl.icon;
            return (
              <button
                key={tpl.type}
                onClick={() => addNode(tpl.type)}
                className="w-full flex items-center gap-2.5 px-3 py-2.5 text-sm rounded-[var(--radius-md)] transition-all duration-150 cursor-pointer"
                style={{ color: 'var(--text-primary)' }}
                onMouseEnter={(e) => { e.currentTarget.style.background = 'var(--bg-tertiary)'; }}
                onMouseLeave={(e) => { e.currentTarget.style.background = ''; }}
              >
                <div className="p-1 rounded-[var(--radius-sm)]" style={{ background: 'var(--accent-subtle)' }}>
                  <Icon size={14} style={{ color: 'var(--accent-primary)' }} />
                </div>
                <span>{t(tpl.labelKey)}</span>
              </button>
            );
          })}
        </div>

        {/* Canvas */}
        <div className="flex-1 min-w-0">
          <DAGViewer
            nodes={nodes}
            edges={edges}
            mode="editor"
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onNodeClick={handleNodeClick}
            onPaneClick={handlePaneClick}
            selectedNodeId={selectedNodeId || undefined}
          />
        </div>

        {/* Right Panel: Node Properties */}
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
        onClose={() => { setShowRunModal(false); setRunNodeInputs({}); }}
        title={t('editor.runModal.title')}
        width={520}
        footer={
          <>
            <Button variant="secondary" onClick={() => { setShowRunModal(false); setRunNodeInputs({}); }}>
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

// ===== Node Properties Panel =====
interface NodePropsPanelProps {
  node: Node;
  protocols: Protocol[];
  protocolSchema: Protocol | null;
  onUpdate: (field: string, value: unknown) => void;
  onDelete: () => void;
  onClose: () => void;
}

function NodePropsPanel({ node, protocols, protocolSchema, onUpdate, onDelete, onClose }: NodePropsPanelProps) {
  const { locale, t } = useI18n();
  const data = node.data as Record<string, unknown>;
  const nodeType = (data.nodeType as string) || 'task';
  const protocol = (data.protocol as string) || '';
  const config = (data.config as Record<string, unknown>) || {};
  const isEditable = nodeType === 'task' || nodeType === 'branch';

  return (
    <div
      className="w-72 flex-shrink-0 flex flex-col overflow-hidden"
      style={{ borderLeft: '1px solid var(--border-subtle)', background: 'var(--bg-secondary)' }}
    >
      {/* Header */}
      <div
        className="flex items-center justify-between px-4 h-12"
        style={{ borderBottom: '1px solid var(--border-subtle)' }}
      >
        <span className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>{t('editor.props.title')}</span>
        <button
          onClick={onClose}
          className="p-1 rounded-[var(--radius-sm)] transition-colors"
          style={{ color: 'var(--text-muted)' }}
          onMouseEnter={(e) => {
            e.currentTarget.style.background = 'var(--bg-tertiary)';
            e.currentTarget.style.color = 'var(--text-primary)';
          }}
          onMouseLeave={(e) => {
            e.currentTarget.style.background = '';
            e.currentTarget.style.color = 'var(--text-muted)';
          }}
        >
          ✕
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-4 space-y-4">
        {/* ID (read-only) */}
        <div>
          <label className="block text-[11px] font-medium mb-1.5" style={{ color: 'var(--text-muted)' }}>ID</label>
          <div
            className="text-xs font-mono px-2.5 py-1.5 rounded-[var(--radius-sm)]"
            style={{ background: 'var(--bg-input)', color: 'var(--text-secondary)', border: '1px solid var(--border-subtle)' }}
          >
            {node.id}
          </div>
        </div>

        {/* Name */}
        <Input
          label={t('editor.props.name')}
          type="text"
          value={(data.label as string) || ''}
          onChange={(e) => onUpdate('label', e.target.value)}
        />

        {/* Type (read-only) */}
        <div>
          <label className="block text-[11px] font-medium mb-1.5" style={{ color: 'var(--text-muted)' }}>{t('editor.props.type')}</label>
          <Badge variant="default">{nodeType}</Badge>
        </div>

        {(nodeType === 'task' || nodeType === 'branch') && (
          <Input
            label={t('editor.props.progressWeight')}
            type="number"
            min={0}
            max={100}
            placeholder={t('editor.props.progressWeightPlaceholder')}
            value={data.progressWeight === undefined ? '' : String(data.progressWeight)}
            onChange={(e) => onUpdate('progressWeight', e.target.value)}
          />
        )}

        {/* Protocol select */}
        {isEditable && (
          <div className="flex flex-col gap-1.5">
            <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>{t('editor.props.protocol')}</label>
            <select
              value={protocol}
              onChange={(e) => onUpdate('protocol', e.target.value)}
              className="w-full px-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none transition-all"
              style={{
                background: 'var(--bg-input)',
                borderColor: 'var(--border-default)',
                color: 'var(--text-primary)',
              }}
              onFocus={(e) => { e.currentTarget.style.borderColor = 'var(--accent-primary)'; }}
              onBlur={(e) => { e.currentTarget.style.borderColor = 'var(--border-default)'; }}
            >
              <option value="">{t('editor.props.selectProtocol')}</option>
              {protocols.map((p) => (
                <option key={p.name} value={p.name}>
                  {p.display_name || p.name}
                </option>
              ))}
            </select>
            {protocolSchema && (
              <p className="text-[11px]" style={{ color: 'var(--text-muted)' }}>
                {getProtocolDescription(locale, protocolSchema.name, protocolSchema.description)}
              </p>
            )}
          </div>
        )}

        {/* Config fields */}
        {isEditable && protocolSchema && protocolSchema.config_schema?.fields.length > 0 && (
          <div className="space-y-3">
            <div className="flex items-center justify-between">
              <div className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
                {t('editor.props.configParams')}
              </div>
              {config.execMode === 'async' && <Badge variant="purple">{t('editor.props.asyncTask')}</Badge>}
            </div>
            {protocolSchema.config_schema.fields
              .filter((field: ConfigField) => {
                if (field.name === 'taskTimeout' || field.name === 'heartbeatTimeout') {
                  return config.execMode === 'async';
                }
                return true;
              })
              .map((field: ConfigField) => (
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

        {/* Manual config editing */}
        {isEditable && protocol && !protocolSchema && (
          <div className="space-y-3">
            <div className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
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
              onClick={() => {
                const key = prompt(t('editor.props.paramPrompt'));
                if (key) onUpdate(`config.${key}`, '');
              }}
              className="flex items-center gap-1 text-xs font-medium px-2 py-1.5 rounded-[var(--radius-sm)] transition-colors"
              style={{ color: 'var(--accent-primary)' }}
              onMouseEnter={(e) => { e.currentTarget.style.background = 'var(--accent-subtle)'; }}
              onMouseLeave={(e) => { e.currentTarget.style.background = ''; }}
            >
              <Plus size={12} /> {t('editor.props.addParam')}
            </button>
          </div>
        )}
      </div>

      {/* Footer */}
      <div className="p-4" style={{ borderTop: '1px solid var(--border-subtle)' }}>
        <Button variant="danger" size="sm" className="w-full" onClick={onDelete}>
          {t('editor.props.deleteNode')}
        </Button>
      </div>
    </div>
  );
}

const SELECT_OPTION_LABELS: Record<string, Record<string, { zh: string; en: string }>> = {
  execMode: {
    sync: { zh: '同步执行 (sync)', en: 'Synchronous (sync)' },
    async: { zh: '异步长任务 (async)', en: 'Async long-task (async)' },
  },
};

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
  const defaultVal = field.default_value ?? field.default ?? '';
  const strValue = value !== undefined && value !== null ? String(value) : defaultVal;
  const activeGroupID = useAuthStore((s) => s.activeGroupID);
  const [groupEnvVars, setGroupEnvVars] = useState<GroupEnvVar[]>([]);

  useEffect(() => {
    if (field.name !== 'envKeys') return;
    let active = true;
    envVarApi.list({ group_id: activeGroupID || undefined }).then((items) => {
      if (active) setGroupEnvVars(items);
    }).catch(() => {});
    return () => { active = false; };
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
          hint={fieldDesc}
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
                  className="px-2 py-0.5 text-[11px] font-mono rounded-[var(--radius-sm)] border transition-colors"
                  style={{
                    background: active ? 'var(--accent-subtle)' : 'var(--bg-input)',
                    borderColor: active ? 'var(--accent-primary)' : 'var(--border-default)',
                    color: active ? 'var(--accent-primary)' : 'var(--text-secondary)',
                  }}
                  title={item.description || item.key}
                >
                  {active ? '✓ ' : '+ '}{item.key}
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
        className={field.name === 'code' ? 'font-mono text-xs' : undefined}
        placeholder={fieldDesc}
      />
    );
  }

  if (field.type === 'select' && field.options?.length) {
    const optionLabels = SELECT_OPTION_LABELS[field.name];
    return (
      <div className="flex flex-col gap-1.5">
        <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
          {fieldLabel} {field.required && <span style={{ color: 'var(--danger)' }}>*</span>}
        </label>
        <select
          value={strValue}
          onChange={(e) => onChange(e.target.value)}
          className="w-full px-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none transition-all"
          style={{
            background: 'var(--bg-input)',
            borderColor: 'var(--border-default)',
            color: 'var(--text-primary)',
          }}
        >
          {!defaultVal && <option value="">{locale === 'zh' ? '选择...' : 'Select...'}</option>}
          {field.options.map((opt) => (
            <option key={opt} value={opt}>{optionLabels?.[opt]?.[locale] || opt}</option>
          ))}
        </select>
        {fieldDesc && (
          <span className="text-[11px] leading-snug" style={{ color: 'var(--text-muted)' }}>
            {fieldDesc}
          </span>
        )}
      </div>
    );
  }

  if (field.type === 'boolean') {
    return (
      <div className="flex items-center justify-between py-1">
        <label className="text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
          {fieldLabel} {field.required && <span style={{ color: 'var(--danger)' }}>*</span>}
        </label>
        <input
          type="checkbox"
          checked={strValue === 'true' || strValue === '1'}
          onChange={(e) => onChange(e.target.checked ? 'true' : 'false')}
          className="rounded"
        />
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
      placeholder={defaultVal ? (locale === 'zh' ? `默认 ${defaultVal}` : `Default ${defaultVal}`) : fieldDesc}
      hint={fieldDesc}
    />
  );
}
