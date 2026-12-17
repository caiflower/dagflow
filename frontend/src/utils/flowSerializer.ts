/**
 * Flow ↔ ReactFlow 节点/边双向转换
 */
import type { Node, Edge } from '@xyflow/react';
import type { FlowNode, FlowEdge } from '../types';
import { getEdgeColor, getProtocolIcon } from './stateColor';

// ===== Flow → ReactFlow =====

/** FlowNode[] → ReactFlow Node[] */
export function flowNodesToReactFlow(nodes: FlowNode[], nodeStates?: Record<string, string>): Node[] {
  return nodes.map((fn) => {
    const state = nodeStates?.[fn.id];
    return {
      id: fn.id,
      type: fn.type,
      position: fn.position || { x: 100, y: 100 },
      data: {
        label: fn.name,
        nodeType: fn.type,
        protocol: fn.protocol,
        config: fn.config,
        progressWeight: fn.progressWeight,
        state: state || 'pending',
        icon: getProtocolIcon(fn.protocol),
      },
    };
  });
}

/** FlowEdge[] → ReactFlow Edge[] */
export function flowEdgesToReactFlow(edges: FlowEdge[]): Edge[] {
  return edges.map((fe) => {
    const colors = getEdgeColor(fe.type);
    return {
      id: fe.id,
      source: fe.source,
      target: fe.target,
      type: fe.type === 'data' ? 'data' : fe.type === 'control+data' ? 'mixed' : 'control',
      label: colors.label,
      style: { stroke: colors.stroke, strokeWidth: 2 },
      animated: fe.type === 'data',
      data: { edgeType: fe.type, expr: fe.expr },
    };
  });
}

// ===== ReactFlow → Flow =====

/** ReactFlow Node[] → FlowNode[] */
export function reactFlowToFlowNodes(nodes: Node[]): FlowNode[] {
  return nodes.map((n) => ({
    id: n.id,
    name: (n.data as { label?: string })?.label || n.id,
    type: ((n.data as { nodeType?: string })?.nodeType || n.type || 'task') as FlowNode['type'],
    protocol: (n.data as { protocol?: string })?.protocol || '',
    config: (n.data as { config?: Record<string, unknown> })?.config || {},
    position: { x: n.position.x, y: n.position.y },
    ...(typeof (n.data as { progressWeight?: unknown })?.progressWeight === 'number'
      ? { progressWeight: (n.data as { progressWeight: number }).progressWeight }
      : {}),
  }));
}

/** ReactFlow Edge[] → FlowEdge[] */
export function reactFlowToFlowEdges(edges: Edge[]): FlowEdge[] {
  return edges.map((e) => ({
    id: e.id,
    source: e.source,
    target: e.target,
    type: ((e.data as { edgeType?: string })?.edgeType || 'control') as FlowEdge['type'],
    expr: (e.data as { expr?: string })?.expr,
  }));
}

// ===== JSON 序列化 =====

/** 从 Flow JSON 字符串解析节点 */
export function parseNodesJSON(json: string): FlowNode[] {
  try { return json ? JSON.parse(json) : []; } catch { return []; }
}

/** 从 Flow JSON 字符串解析边 */
export function parseEdgesJSON(json: string): FlowEdge[] {
  try { return json ? JSON.parse(json) : []; } catch { return []; }
}

/** 序列化节点为 JSON 字符串 */
export function serializeNodes(nodes: FlowNode[]): string {
  return JSON.stringify(nodes, null, 2);
}

/** 序列化边为 JSON 字符串 */
export function serializeEdges(edges: FlowEdge[]): string {
  return JSON.stringify(edges, null, 2);
}

export interface ImportedFlowPayload {
  name: string;
  description: string;
  nodes: FlowNode[];
  edges: FlowEdge[];
}

const VALID_NODE_TYPES = new Set<FlowNode['type']>(['task', 'branch', 'start', 'end']);
const VALID_EDGE_TYPES = new Set<FlowEdge['type']>(['control', 'data', 'control+data']);

/**
 * Parse a Flow JSON payload from either backend API format (config_json, position_x/y)
 * or frontend FlowNode format (config, position).
 */
export function parseImportedFlowJSON(rawText: string): ImportedFlowPayload {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch (err) {
    throw new Error(`JSON 格式错误: ${err instanceof Error ? err.message : '无法解析'}`, { cause: err });
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('JSON 根节点必须是一个对象');
  }

  const obj = parsed as Record<string, unknown>;
  const name = typeof obj.name === 'string' ? obj.name.trim() : '';
  if (!name) {
    throw new Error('缺少必填字段 "name"（Flow 名称）');
  }
  const description = typeof obj.description === 'string' ? obj.description : '';

  if (!Array.isArray(obj.nodes) || obj.nodes.length === 0) {
    throw new Error('缺少必填字段 "nodes"（至少包含 1 个节点）');
  }

  const nodes: FlowNode[] = obj.nodes.map((item, idx) => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new Error(`nodes[${idx}] 必须是对象`);
    }
    const n = item as Record<string, unknown>;
    const id = typeof n.id === 'string' && n.id.trim() ? n.id.trim() : `node_${idx + 1}`;
    const nodeName = typeof n.name === 'string' && n.name.trim() ? n.name.trim() : id;
    const rawType = typeof n.type === 'string' ? n.type : 'task';
    if (!VALID_NODE_TYPES.has(rawType as FlowNode['type'])) {
      throw new Error(`nodes[${idx}] 的 type "${rawType}" 无效，仅支持 task/branch/start/end`);
    }
    const protocol = typeof n.protocol === 'string' ? n.protocol : '';

    let config: Record<string, unknown> = {};
    if (n.config && typeof n.config === 'object' && !Array.isArray(n.config)) {
      config = n.config as Record<string, unknown>;
    } else if (typeof n.config_json === 'string' && n.config_json.trim()) {
      try {
        const cfgParsed = JSON.parse(n.config_json);
        if (cfgParsed && typeof cfgParsed === 'object' && !Array.isArray(cfgParsed)) {
          config = cfgParsed as Record<string, unknown>;
        }
      } catch (err) {
        throw new Error(`nodes[${idx}] ("${nodeName}") 的 config_json 不是合法 JSON`, { cause: err });
      }
    }

    const rawWeight = Number(n.progressWeight ?? n.progress_weight);
    const progressWeight = Number.isFinite(rawWeight) && rawWeight > 0 ? rawWeight : undefined;

    let position: { x: number; y: number } | undefined;
    if (n.position && typeof n.position === 'object' && !Array.isArray(n.position)) {
      const p = n.position as Record<string, unknown>;
      position = { x: Number(p.x) || 0, y: Number(p.y) || 0 };
    } else if (n.position_x !== undefined || n.position_y !== undefined) {
      position = { x: Number(n.position_x) || 0, y: Number(n.position_y) || 0 };
    }

    return {
      id,
      name: nodeName,
      type: rawType as FlowNode['type'],
      protocol,
      config,
      ...(position ? { position } : {}),
      ...(progressWeight !== undefined ? { progressWeight } : {}),
    };
  });

  const rawEdges = obj.edges === undefined ? [] : obj.edges;
  if (!Array.isArray(rawEdges)) {
    throw new Error('字段 "edges" 必须是数组');
  }

  const edges: FlowEdge[] = rawEdges.map((item, idx) => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new Error(`edges[${idx}] 必须是对象`);
    }
    const e = item as Record<string, unknown>;
    const source = typeof e.source === 'string' ? e.source.trim() : '';
    const target = typeof e.target === 'string' ? e.target.trim() : '';
    if (!source || !target) {
      throw new Error(`edges[${idx}] 缺少必填字段 source 或 target`);
    }
    const rawEdgeType = typeof e.type === 'string' && e.type ? e.type : 'control';
    if (!VALID_EDGE_TYPES.has(rawEdgeType as FlowEdge['type'])) {
      throw new Error(`edges[${idx}] 的 type "${rawEdgeType}" 无效，仅支持 control/data/control+data`);
    }
    const id = typeof e.id === 'string' && e.id.trim() ? e.id.trim() : `e-${source}-${target}`;
    const expr = typeof e.expr === 'string' && e.expr ? e.expr : undefined;

    return {
      id,
      source,
      target,
      type: rawEdgeType as FlowEdge['type'],
      ...(expr ? { expr } : {}),
    };
  });

  return { name, description, nodes, edges };
}

/** Export a Flow into the standard backend-compatible JSON format (matching examples/flows/*.json). */
export function exportFlowToJSON(name: string, description: string, nodes: FlowNode[], edges: FlowEdge[]): string {
  return JSON.stringify(
    {
      name,
      description,
      nodes: nodes.map((n) => ({
        id: n.id,
        name: n.name,
        type: n.type,
        protocol: n.protocol,
        config_json: JSON.stringify(n.config || {}),
        ...(n.progressWeight ? { progressWeight: n.progressWeight } : {}),
        position_x: Math.round(n.position?.x ?? 0),
        position_y: Math.round(n.position?.y ?? 0),
      })),
      edges: edges.map((e) => ({
        id: e.id,
        source: e.source,
        target: e.target,
        type: e.type,
        ...(e.expr ? { expr: e.expr } : {}),
      })),
    },
    null,
    2,
  );
}
