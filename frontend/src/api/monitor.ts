import axios from 'axios';

const api = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL,
  timeout: 30000,
});

export interface TimeSeriesPoint {
  ts: number;
  value: number;
}

export interface TimeSeries {
  name: string;
  labels?: Record<string, string>;
  points: TimeSeriesPoint[];
}

export interface MonitorConfigResponse {
  enabled: boolean;
  provider: string;
  configured: boolean;
  message?: string;
  flows: string[];
  funcs: string[];
  nodes: string[];
}

export interface TaskSummary {
  activeConcurrency: number;
  pendingOverdue: number;
  pendingScheduled: number;
  queueP95Sec: number;
  execP95Sec: number;
  totalCompleted: number;
  successRate: number;
}

export interface TaskMetricsResponse {
  configured: boolean;
  provider: string;
  warning?: string;
  fromMs?: number;
  toMs?: number;
  summary: TaskSummary;
  queueDuration: TimeSeries[];
  execDuration: TimeSeries[];
  concurrency: TimeSeries[];
  throughput: TimeSeries[];
}

export interface SubtaskSummary {
  runningConcurrency: number;
  waitingConcurrency: number;
  queueP95Sec: number;
  execP95Sec: number;
  busyRequeueRate: number;
  receiverQueueDepth: number;
}

export interface SubtaskRankItem {
  taskName: string;
  subtaskName: string;
  queueP95Sec: number;
  execP95Sec: number;
  busyCount: number;
}

export interface SubtaskMetricsResponse {
  configured: boolean;
  provider: string;
  warning?: string;
  fromMs?: number;
  toMs?: number;
  summary: SubtaskSummary;
  queueDuration: TimeSeries[];
  execDuration: TimeSeries[];
  concurrency: TimeSeries[];
  busyRequeue: TimeSeries[];
  receiverQueue: TimeSeries[];
  topSubtasks: SubtaskRankItem[];
}

export interface WorkerSummary {
  totalNodes: number;
  onlineNodes: number;
  offlineNodes: number;
  totalActive: number;
  totalMax: number;
  saturationPct: number;
  callP95Sec: number;
  callErrorRate: number;
}

export interface WorkerNodeStatus {
  nodeId: string;
  address: string;
  status: 'online' | 'offline' | string;
  lastHeartbeat: number;
  functions: string[];
  activeCount: number;
  maxConcurrency: number;
  funcActiveCounts?: Record<string, number>;
  funcMaxConcurrency?: Record<string, number>;
}

export interface WorkerMetricsResponse {
  configured: boolean;
  provider: string;
  warning?: string;
  fromMs?: number;
  toMs?: number;
  summary: WorkerSummary;
  funcSaturation: TimeSeries[];
  callDuration: TimeSeries[];
  callRate: TimeSeries[];
  failoverRate: TimeSeries[];
  nodes: WorkerNodeStatus[];
}

export interface MonitorQueryParams {
  range: string;
  flow?: string;
  subtask?: string;
  protocol?: string;
  func?: string;
  node?: string;
}

export const monitorApi = {
  getConfig: () =>
    api.get<MonitorConfigResponse>('/monitor/config').then((r) => r.data),
  getTasks: (params: MonitorQueryParams, signal?: AbortSignal) =>
    api.get<TaskMetricsResponse>('/monitor/tasks', { params, signal }).then((r) => r.data),
  getSubtasks: (params: MonitorQueryParams, signal?: AbortSignal) =>
    api.get<SubtaskMetricsResponse>('/monitor/subtasks', { params, signal }).then((r) => r.data),
  getWorkers: (params: MonitorQueryParams, signal?: AbortSignal) =>
    api.get<WorkerMetricsResponse>('/monitor/workers', { params, signal }).then((r) => r.data),
};
