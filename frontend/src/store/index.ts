import { create } from 'zustand';
import type { Flow, FlowNode, FlowEdge, Protocol, Execution, NodeInput } from '../types';
import { flowApi, protocolApi, executionApi } from '../api/client';

interface FlowStore {
  flows: Flow[];
  total: number;
  currentFlow: Flow | null;
  loading: boolean;
  loadFlows: (page?: number, name?: string) => Promise<void>;
  loadFlow: (id: string) => Promise<void>;
  createFlow: (data: { name: string; description: string; nodes: FlowNode[]; edges: FlowEdge[] }) => Promise<Flow>;
  deleteFlow: (id: string) => Promise<void>;
  setCurrentFlow: (flow: Flow | null) => void;
}

export const useFlowStore = create<FlowStore>((set) => ({
  flows: [],
  total: 0,
  currentFlow: null,
  loading: false,

  loadFlows: async (page = 1, name = '') => {
    set({ loading: true });
    try {
      const result = await flowApi.list(page, 20, name);
      set({ flows: result.items || [], total: result.total || 0 });
    } finally {
      set({ loading: false });
    }
  },

  loadFlow: async (id: string) => {
    set({ loading: true });
    try {
      const flow = await flowApi.get(id);
      set({ currentFlow: flow });
    } finally {
      set({ loading: false });
    }
  },

  createFlow: async (data) => {
    const flow = await flowApi.create(data);
    set((s) => ({ flows: [flow, ...s.flows], total: s.total + 1 }));
    return flow;
  },

  deleteFlow: async (id: string) => {
    await flowApi.delete(id);
    set((s) => ({
      flows: s.flows.filter((f) => f.id !== id),
      total: Math.max(0, s.total - 1),
    }));
  },

  setCurrentFlow: (flow) => set({ currentFlow: flow }),
}));

interface ProtocolStore {
  protocols: Protocol[];
  loadProtocols: () => Promise<void>;
}

export const useProtocolStore = create<ProtocolStore>((set) => ({
  protocols: [],
  loadProtocols: async () => {
    const protocols = await protocolApi.list();
    set({ protocols });
  },
}));

const activePollers = new Map<string, ReturnType<typeof setTimeout>>();

export function isExecutionActive(exec: Execution): boolean {
  if (exec.state === 'running' || exec.state === 'pending') {
    return true;
  }
  return Boolean(exec.nodes?.some((n) => n.state === 'running' || n.state === 'waiting'));
}

interface ExecutionStore {
  executions: Execution[];
  execDetails: Record<string, Execution>;
  currentExec: Execution | null;
  loading: boolean;
  total: number;
  runFlow: (flowId: string, nodeInputs?: NodeInput[]) => Promise<Execution>;
  setExecDetail: (exec: Execution) => void;
  pollExecution: (id: string) => void;
  stopPolling: (id: string) => void;
  stopAllPolling: () => void;
  loadExecutions: (page?: number, pageSize?: number, flowId?: string) => Promise<void>;
}

export const useExecutionStore = create<ExecutionStore>((set, get) => ({
  executions: [],
  execDetails: {},
  currentExec: null,
  loading: false,
  total: 0,

  setExecDetail: (exec: Execution) => {
    set((s) => ({
      currentExec: s.currentExec?.id === exec.id ? exec : s.currentExec,
      execDetails: { ...s.execDetails, [exec.id]: exec },
    }));
  },

  runFlow: async (flowId: string, nodeInputs?: NodeInput[]) => {
    const exec = await executionApi.run(flowId, nodeInputs);
    set((s) => ({
      executions: [exec, ...s.executions],
      execDetails: { ...s.execDetails, [exec.id]: exec },
      currentExec: exec,
      total: s.total + 1,
    }));
    get().pollExecution(exec.id);
    return exec;
  },

  stopPolling: (id: string) => {
    const timer = activePollers.get(id);
    if (timer) {
      clearTimeout(timer);
      activePollers.delete(id);
    }
  },

  stopAllPolling: () => {
    for (const timer of activePollers.values()) {
      clearTimeout(timer);
    }
    activePollers.clear();
  },

  pollExecution: (id: string) => {
    get().stopPolling(id);

    let consecutiveErrors = 0;
    const maxConsecutiveErrors = 3;

    const poll = async () => {
      activePollers.delete(id);
      try {
        const exec = await executionApi.get(id);
        consecutiveErrors = 0;
        set((s) => ({
          currentExec: s.currentExec?.id === id ? exec : s.currentExec,
          execDetails: { ...s.execDetails, [id]: exec },
          executions: s.executions.map((e) => (e.id === id ? exec : e)),
        }));
        if (isExecutionActive(exec)) {
          activePollers.set(id, setTimeout(poll, 2000));
        }
      } catch {
        consecutiveErrors += 1;
        if (consecutiveErrors < maxConsecutiveErrors) {
          activePollers.set(id, setTimeout(poll, 2000));
        }
      }
    };

    activePollers.set(id, setTimeout(poll, 1000));
  },

  loadExecutions: async (page = 1, pageSize = 20, flowId?: string) => {
    set({ loading: true });
    try {
      const result = await executionApi.list(page, pageSize, flowId);
      set({ executions: result.items || [], total: result.total || 0 });
    } finally {
      set({ loading: false });
    }
  },
}));
