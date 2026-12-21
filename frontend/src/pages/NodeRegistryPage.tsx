import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { NodeDetail } from '../api/client';
import { nodeApi } from '../api/client';
import Badge from '../components/ui/Badge';
import Input from '../components/ui/Input';
import { RefreshCw, Server, Loader2 } from 'lucide-react';

function formatHeartbeat(ts: number): string {
  if (!ts) return '-';
  const diff = Math.floor((Date.now() - ts * 1000) / 1000);
  if (diff < 5) return 'just now';
  if (diff < 60) return `${diff}s ago`;
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
  return `${Math.floor(diff / 3600)}h ago`;
}

export default function NodeRegistryPage() {
  const [nodes, setNodes] = useState<NodeDetail[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [search, setSearch] = useState('');
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [refreshInterval, setRefreshInterval] = useState(5);
  const [initialLoad, setInitialLoad] = useState(true);
  const intervalRef = useRef<ReturnType<typeof setInterval>>(null);

  const fetchNodes = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const data = await nodeApi.list();
      setNodes(data);
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Failed to fetch nodes');
    } finally {
      setLoading(false);
      setInitialLoad(false);
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    nodeApi.list()
      .then((data) => {
        if (!cancelled) {
          setNodes(data);
          setError(null);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : 'Failed to fetch nodes');
        }
      })
      .finally(() => {
        if (!cancelled) {
          setInitialLoad(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (autoRefresh) {
      intervalRef.current = setInterval(fetchNodes, refreshInterval * 1000);
    }
    return () => {
      if (intervalRef.current) clearInterval(intervalRef.current);
    };
  }, [autoRefresh, refreshInterval, fetchNodes]);

  const filtered = useMemo(() => {
    if (!search) return nodes;
    const s = search.toLowerCase();
    return nodes.filter(
      (n) =>
        n.node_id.toLowerCase().includes(s) ||
        n.address.toLowerCase().includes(s) ||
        n.functions.some((f) => f.toLowerCase().includes(s))
    );
  }, [nodes, search]);

  const onlineCount = nodes.filter((n) => n.status === 'online').length;
  const offlineCount = nodes.length - onlineCount;

  return (
    <div className="max-w-[1440px] mx-auto px-8 py-7 space-y-6 animate-fade-in">
      {/* Header */}
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h1 className="text-[26px] font-bold tracking-tight" style={{ color: 'var(--text-primary)' }}>
            节点管理
          </h1>
          <p className="text-sm mt-1" style={{ color: 'var(--text-secondary)' }}>
            查看已注册的 RemoteFunc 执行器节点、在线心跳与两级并发容量
          </p>
        </div>
        <div className="flex items-center gap-3">
          <div className="flex items-center gap-2">
            <label className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
              自动刷新
            </label>
            <label className="relative inline-flex items-center cursor-pointer">
              <input
                type="checkbox"
                checked={autoRefresh}
                onChange={(e) => setAutoRefresh(e.target.checked)}
                className="sr-only peer"
              />
              <div className="w-8 h-4.5 rounded-full peer peer-checked:bg-[var(--accent-primary)] bg-[var(--bg-tertiary)] transition-colors" />
              <div className="absolute left-0.5 top-0.25 w-3.5 h-3.5 rounded-full bg-white shadow-sm peer-checked:translate-x-3.5 transition-transform" />
            </label>
            <select
              value={refreshInterval}
              onChange={(e) => setRefreshInterval(Number(e.target.value))}
              className="text-xs rounded-lg px-2.5 py-1.5 outline-none"
              style={{
                background: 'var(--bg-secondary)',
                border: '1px solid var(--border-default)',
                color: 'var(--text-primary)',
                boxShadow: 'var(--shadow-sm)',
              }}
            >
              <option value={5}>5s</option>
              <option value={10}>10s</option>
              <option value={30}>30s</option>
              <option value={60}>60s</option>
            </select>
          </div>
          <button
            onClick={fetchNodes}
            disabled={loading}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-lg transition-all duration-150"
            style={{
              background: 'var(--bg-secondary)',
              color: 'var(--text-primary)',
              border: '1px solid var(--border-default)',
              boxShadow: 'var(--shadow-sm)',
              opacity: loading ? 0.7 : 1,
              cursor: loading ? 'not-allowed' : 'pointer',
            }}
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </button>
        </div>
      </div>

      {/* Stats Summary Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <div className="surface-card px-5 py-4">
          <div className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>已注册节点</div>
          <div className="text-2xl font-bold mt-1.5 tabular-nums" style={{ color: 'var(--text-primary)' }}>{nodes.length}</div>
        </div>
        <div className="surface-card px-5 py-4">
          <div className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>在线节点</div>
          <div className="text-2xl font-bold mt-1.5 tabular-nums" style={{ color: 'var(--success)' }}>{onlineCount}</div>
        </div>
        <div className="surface-card px-5 py-4">
          <div className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>离线节点</div>
          <div className="text-2xl font-bold mt-1.5 tabular-nums" style={{ color: offlineCount > 0 ? 'var(--danger)' : 'var(--text-muted)' }}>{offlineCount}</div>
        </div>
      </div>

      {/* Search */}
      <Input
        placeholder="按节点 ID、地址或函数名搜索..."
        value={search}
        onChange={(e) => setSearch(e.target.value)}
      />

      {/* Error */}
      {error && (
        <div
          className="px-4 py-3 rounded-lg text-sm"
          style={{
            background: 'var(--danger-subtle)',
            border: '1px solid var(--danger)',
            color: 'var(--danger)',
          }}
        >
          {error}
        </div>
      )}

      {/* Table with spinner */}
      <div className="relative">
        <div className="rounded-xl overflow-hidden" style={{ border: '1px solid var(--border-subtle)' }}>
          <table className="w-full text-sm">
            <thead style={{ background: 'var(--bg-secondary)' }}>
              <tr style={{ borderBottom: '1px solid var(--border-subtle)' }}>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Node ID</th>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Address</th>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Functions</th>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Concurrency</th>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Status</th>
                <th className="text-left px-4 py-3 font-medium" style={{ color: 'var(--text-secondary)' }}>Last Heartbeat</th>
              </tr>
            </thead>
            <tbody>
              {initialLoad && (
                <tr>
                  <td colSpan={6} className="text-center py-16">
                    <Loader2 className="mx-auto mb-2 animate-spin" size={24} style={{ color: 'var(--accent-primary)' }} />
                    <p className="text-sm" style={{ color: 'var(--text-muted)' }}>Loading nodes...</p>
                  </td>
                </tr>
              )}
              {!initialLoad && filtered.length === 0 && (
                <tr>
                  <td colSpan={6} className="text-center py-16">
                    <Server className="mx-auto mb-3 opacity-20" size={40} style={{ color: 'var(--text-muted)' }} />
                    <p className="text-sm" style={{ color: 'var(--text-muted)' }}>
                      {search ? 'No nodes match your search' : 'No nodes registered yet'}
                    </p>
                    <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
                      {search ? 'Try a different search term' : 'Remote function nodes will appear here once they register'}
                    </p>
                  </td>
                </tr>
              )}
              {!initialLoad && filtered.map((node) => (
                <tr
                  key={node.node_id}
                  style={{ borderBottom: '1px solid var(--border-subtle)' }}
                  className="transition-colors duration-100"
                  onMouseEnter={(e) => { e.currentTarget.style.background = 'var(--bg-secondary)'; }}
                  onMouseLeave={(e) => { e.currentTarget.style.background = ''; }}
                >
                  <td className="px-4 py-3 font-mono text-xs" style={{ color: 'var(--text-primary)' }}>{node.node_id}</td>
                  <td className="px-4 py-3 font-mono text-xs" style={{ color: 'var(--text-secondary)' }}>{node.address}</td>
                  <td className="px-4 py-3">
                    <div className="flex flex-wrap gap-1">
                      {node.functions.map((fn) => {
                        const fMax = node.func_max_concurrency?.[fn] ?? 0;
                        const fAct = node.func_active_counts?.[fn] ?? 0;
                        const label = fMax > 0 ? `${fn} (${fAct}/${fMax})` : fAct > 0 ? `${fn} (${fAct})` : fn;
                        return <Badge key={fn} variant="subtle">{label}</Badge>;
                      })}
                    </div>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs">
                    {(() => {
                      const active = node.active_count ?? 0;
                      const max = node.max_concurrency ?? 0;
                      if (max <= 0) {
                        return <span style={{ color: 'var(--text-muted)' }}>{active} / ∞</span>;
                      }
                      const pct = Math.min(100, Math.round((active / max) * 100));
                      const barColor = pct >= 90 ? 'var(--danger)' : pct >= 70 ? 'var(--warning, #f59e0b)' : 'var(--success)';
                      return (
                        <div className="flex items-center gap-2 min-w-[110px]">
                          <div className="flex-1 h-1.5 rounded-full overflow-hidden" style={{ background: 'var(--bg-tertiary)' }}>
                            <div className="h-full rounded-full transition-all" style={{ width: `${pct}%`, background: barColor }} />
                          </div>
                          <span style={{ color: 'var(--text-primary)' }}>{active}/{max}</span>
                        </div>
                      );
                    })()}
                  </td>
                  <td className="px-4 py-3">
                    <Badge variant={node.status === 'online' ? 'success' : 'danger'} dot>
                      {node.status === 'online' ? 'Online' : 'Offline'}
                    </Badge>
                  </td>
                  <td className="px-4 py-3" style={{ color: 'var(--text-muted)' }}>
                    {formatHeartbeat(node.last_heartbeat)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {/* Refresh spinner overlay */}
        {loading && !initialLoad && (
          <div
            className="absolute inset-0 rounded-xl flex items-center justify-center z-10"
            style={{ background: 'rgba(255,255,255,0.4)' }}
          >
            <Loader2 className="animate-spin" size={24} style={{ color: 'var(--accent-primary)' }} />
          </div>
        )}
      </div>
    </div>
  );
}
