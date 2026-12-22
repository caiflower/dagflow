import axios from 'axios';
import type { Flow, FlowNode, FlowEdge, Protocol, Execution, NodeInput, PageResult } from '../types';

export class ApiError extends Error {
  code: number;
  type: string;
  constructor(code: number, message: string, type: string) {
    super(message);
    this.name = 'ApiError';
    this.code = code;
    this.type = type;
  }
}

export const AUTH_TOKEN_KEY = 'dagflow_auth_token';
export const ACTIVE_GROUP_KEY = 'dagflow_active_group_id';

const api = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL,
  timeout: 30000,
});

api.interceptors.request.use((config) => {
  const token = localStorage.getItem(AUTH_TOKEN_KEY);
  if (token) {
    config.headers.set('Authorization', `Bearer ${token}`);
  }
  const activeGroupID = localStorage.getItem(ACTIVE_GROUP_KEY);
  if (activeGroupID) {
    config.headers.set('X-Group-ID', activeGroupID);
  }
  return config;
});

api.interceptors.response.use(
  (response) => response,
  (err: unknown) => {
    if (axios.isAxiosError(err)) {
      if (err.response?.status === 401) {
        const reqUrl = err.config?.url || '';
        if (
          !reqUrl.includes('/auth/login') &&
          !reqUrl.includes('/auth/logout') &&
          !reqUrl.includes('/auth/config') &&
          !reqUrl.includes('/auth/sso/')
        ) {
          localStorage.removeItem(AUTH_TOKEN_KEY);
          window.dispatchEvent(new CustomEvent('dagflow:unauthorized'));
        }
      }
      const apiErr = err.response?.data?.error;
      if (apiErr && typeof apiErr.message === 'string') {
        return Promise.reject(new ApiError(apiErr.code ?? err.response?.status ?? 500, apiErr.message, apiErr.type ?? 'ApiError'));
      }
      if (err.response) {
        return Promise.reject(new ApiError(err.response.status, err.message, 'HttpError'));
      }
    }
    return Promise.reject(err);
  },
);

/** 解包 GRPC 响应: {requestID, data: <payload>} → payload */
function unwrap<T>(r: { data: { data?: T; error?: { code: number; message: string; type: string } } }): T {
  if (r.data.error) {
    throw new ApiError(r.data.error.code, r.data.error.message, r.data.error.type);
  }
  return r.data.data as T;
}

/** 前端 FlowNode → Proto FlowNode 格式 */
function toProtoNode(n: FlowNode) {
  return {
    id: n.id,
    name: n.name,
    type: n.type,
    protocol: n.protocol,
    config_json: n.config ? JSON.stringify(n.config) : '',
    position_x: n.position?.x ?? 0,
    position_y: n.position?.y ?? 0,
  };
}

function toProtoEdge(e: FlowEdge) {
  return { id: e.id, source: e.source, target: e.target, type: e.type, expr: e.expr };
}

// Flow API
export const flowApi = {
  list: (page = 1, pageSize = 20, name = '') =>
    api.get('/flows', { params: { page, page_size: pageSize, name } }).then(r => unwrap<PageResult<Flow>>(r)),
  get: (id: string) =>
    api.get(`/flows/${id}`).then(r => unwrap<{ flow: Flow }>(r).flow),
  create: (data: { name: string; description: string; nodes: FlowNode[]; edges: FlowEdge[] }) =>
    api.post('/flows', {
      ...data,
      nodes: data.nodes.map(toProtoNode),
      edges: data.edges.map(toProtoEdge),
    }).then(r => unwrap<{ flow: Flow }>(r).flow),
  update: (data: { id: string; name?: string; description?: string; nodes?: FlowNode[]; edges?: FlowEdge[] }) =>
    api.put(`/flows/${data.id}`, {
      ...data,
      nodes: data.nodes?.map(toProtoNode),
      edges: data.edges?.map(toProtoEdge),
    }).then(r => unwrap<{ flow: Flow }>(r).flow),
  delete: (id: string) =>
    api.delete(`/flows/${id}`).then(r => unwrap<{ status: string }>(r)),
  validate: (nodes: FlowNode[], edges: FlowEdge[]) =>
    api.post('/flows/validate', {
      nodes: nodes.map(toProtoNode),
      edges: edges.map(toProtoEdge),
    }).then(r => unwrap<{ valid: boolean; error?: string }>(r)),
};

// Protocol API
export const protocolApi = {
  list: () =>
    api.get('/protocols').then(r => unwrap<{ items: Protocol[] }>(r).items),
  get: (name: string) =>
    api.get(`/protocols/${name}`).then(r => unwrap<{ protocol: Protocol }>(r).protocol),
};

// Execution API
export const executionApi = {
  run: (flowId: string, nodeInputs?: NodeInput[]) =>
    api.post('/executions/run', {
      flow_id: flowId,
      node_inputs: nodeInputs || [],
    }).then(r => unwrap<{ execution: Execution }>(r).execution),
  get: (id: string) =>
    api.get(`/executions/${id}`).then(r => unwrap<{ execution: Execution }>(r).execution),
  list: (page = 1, pageSize = 20, flowId?: string) =>
    api.get('/executions', { params: { page, page_size: pageSize, ...(flowId ? { flow_id: flowId } : {}) } }).then(r => unwrap<PageResult<Execution>>(r)),
  retry: (id: string) =>
    api.post(`/executions/${id}/retry`).then(r => unwrap<{ success: boolean; message: string; reset_subtasks_count: number }>(r)),
  cancel: (id: string) =>
    api.post(`/executions/${id}/cancel`).then(r => unwrap<{ success: boolean; message: string; cancelled_subtasks_count: number }>(r)),
};

// Node Registry types
export interface NodeDetail {
  node_id: string;
  address: string;
  functions: string[];
  status: 'online' | 'offline';
  last_heartbeat: number;
  max_concurrency?: number;
  active_count?: number;
  func_max_concurrency?: Record<string, number>;
  func_active_counts?: Record<string, number>;
}

// Node Registry API
export const nodeApi = {
  list: () =>
    api.get('/nodes').then((r) => unwrap<{ items?: NodeDetail[]; total?: number }>(r)?.items || []),
  get: (id: string) =>
    api.get(`/nodes/${id}`).then((r) => unwrap<{ node: NodeDetail }>(r).node),
};

// Group Encrypted Env Var types
export interface GroupEnvVar {
  id: string;
  group_id: string;
  key: string;
  masked_value: string;
  has_value: boolean;
  description: string;
  created_by: string;
  create_time: string;
  update_time: string;
}

// Group Encrypted Env Var API
export const envVarApi = {
  list: (params?: { group_id?: string; keyword?: string }) =>
    api.get('/env-vars', { params }).then((r) => unwrap<{ items?: GroupEnvVar[] }>(r)?.items || []),
  create: (data: { group_id?: string; key: string; value: string; description?: string }) =>
    api.post('/env-vars', data).then((r) => unwrap<{ item: GroupEnvVar }>(r).item),
  update: (id: string, data: { value?: string; description?: string }) =>
    api.put(`/env-vars/${id}`, data).then((r) => unwrap<{ item: GroupEnvVar }>(r).item),
  delete: (id: string) =>
    api.delete(`/env-vars/${id}`).then((r) => unwrap<{ deleted: boolean }>(r)),
};

export default api;
