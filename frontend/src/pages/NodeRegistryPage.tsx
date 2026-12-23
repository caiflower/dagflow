import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { NodeDetail } from '../api/client';
import { nodeApi } from '../api/client';
import Badge from '../components/ui/Badge';
import Button from '../components/ui/Button';
import Input from '../components/ui/Input';
import PageHeader from '../components/layout/PageHeader';
import { RefreshCw, Server, Loader2 } from 'lucide-react';
import { translate, useI18n, useI18nStore, type Locale } from '../i18n';

function formatHeartbeat(ts: number, locale: Locale): string {
  if (!ts) return '-';
  const diff = Math.max(0, Math.floor((Date.now() - ts * 1000) / 1000));
  if (diff < 5) return translate(locale, 'common.justNow');
  if (diff < 60) return translate(locale, 'common.secondsAgo', { n: diff });
  if (diff < 3600) return translate(locale, 'common.minutesAgo', { n: Math.floor(diff / 60) });
  return translate(locale, 'common.hoursAgo', { n: Math.floor(diff / 3600) });
}

export default function NodeRegistryPage() {
  const { locale, t } = useI18n();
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
      setError(err instanceof Error ? err.message : translate(useI18nStore.getState().locale, 'nodes.fetchFailed'));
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
          setError(err instanceof Error ? err.message : translate(useI18nStore.getState().locale, 'nodes.fetchFailed'));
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
        n.functions.some((f) => f.toLowerCase().includes(s)),
    );
  }, [nodes, search]);

  const onlineCount = nodes.filter((n) => n.status === 'online').length;
  const offlineCount = nodes.length - onlineCount;

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7 space-y-6 animate-fade-in">
      <PageHeader
        title={t('nodes.title')}
        description={t('nodes.description')}
        bottomBorder
        actions={
          <>
            <div className="flex items-center gap-2">
              <label className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
                {t('nodes.autoRefresh')}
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
                className="h-8 text-xs rounded-lg px-2.5 outline-none cursor-pointer border border-[var(--border-subtle)] focus:border-[var(--accent-primary)]"
                style={{
                  background: 'var(--bg-secondary)',
                  color: 'var(--text-primary)',
                }}
              >
                <option value={5}>5s</option>
                <option value={10}>10s</option>
                <option value={30}>30s</option>
                <option value={60}>60s</option>
              </select>
            </div>
            <Button variant="secondary" size="sm" onClick={fetchNodes} disabled={loading}>
              <RefreshCw size={13} className={loading ? 'animate-spin' : ''} />
              {t('common.refresh')}
            </Button>
          </>
        }
      />

      {/* Compact Status Strip + Search */}
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div
          className="inline-flex items-center gap-5 px-4 py-2 rounded-[var(--radius-md)] text-xs"
          style={{
            background: 'var(--bg-secondary)',
            border: '1px solid var(--border-subtle)',
          }}
        >
          <span className="flex items-center gap-1.5">
            <span style={{ color: 'var(--text-muted)' }}>{t('nodes.total')}</span>
            <strong className="font-mono tabular-nums text-sm" style={{ color: 'var(--text-primary)' }}>
              {nodes.length}
            </strong>
          </span>
          <span className="h-3.5 w-px" style={{ background: 'var(--border-subtle)' }} />
          <span className="flex items-center gap-1.5">
            <span className="w-1.5 h-1.5 rounded-full" style={{ background: 'var(--success)' }} />
            <span style={{ color: 'var(--text-muted)' }}>{t('nodes.online')}</span>
            <strong className="font-mono tabular-nums text-sm" style={{ color: 'var(--success)' }}>
              {onlineCount}
            </strong>
          </span>
          <span className="h-3.5 w-px" style={{ background: 'var(--border-subtle)' }} />
          <span className="flex items-center gap-1.5">
            <span
              className="w-1.5 h-1.5 rounded-full"
              style={{ background: offlineCount > 0 ? 'var(--danger)' : 'var(--text-muted)' }}
            />
            <span style={{ color: 'var(--text-muted)' }}>{t('nodes.offline')}</span>
            <strong
              className="font-mono tabular-nums text-sm"
              style={{ color: offlineCount > 0 ? 'var(--danger)' : 'var(--text-muted)' }}
            >
              {offlineCount}
            </strong>
          </span>
        </div>

        <div className="w-full sm:w-80">
          <Input
            placeholder={t('nodes.searchPlaceholder')}
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>
      </div>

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
        <div className="surface-card overflow-x-auto">
          <table className="w-full text-sm">
            <thead style={{ background: 'var(--bg-primary)' }}>
              <tr style={{ borderBottom: '1px solid var(--border-subtle)' }}>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.nodeId')}</th>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.address')}</th>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.functions')}</th>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.concurrency')}</th>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.status')}</th>
                <th className="text-left px-4 py-3 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>{t('nodes.col.lastHeartbeat')}</th>
              </tr>
            </thead>
            <tbody>
              {initialLoad && (
                <tr>
                  <td colSpan={6} className="text-center py-16">
                    <Loader2 className="mx-auto mb-2 animate-spin" size={24} style={{ color: 'var(--accent-primary)' }} />
                    <p className="text-sm" style={{ color: 'var(--text-muted)' }}>{t('nodes.loading')}</p>
                  </td>
                </tr>
              )}
              {!initialLoad && filtered.length === 0 && (
                <tr>
                  <td colSpan={6} className="text-center py-16">
                    <Server className="mx-auto mb-3 opacity-30" size={36} style={{ color: 'var(--text-muted)' }} />
                    <p className="text-sm" style={{ color: 'var(--text-muted)' }}>
                      {search ? t('nodes.empty.searchTitle') : t('nodes.empty.title')}
                    </p>
                    <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
                      {search ? t('nodes.empty.searchDesc') : t('nodes.empty.desc')}
                    </p>
                  </td>
                </tr>
              )}
              {!initialLoad && filtered.map((node) => (
                <tr
                  key={node.node_id}
                  style={{ borderBottom: '1px solid var(--border-subtle)' }}
                  className="transition-colors duration-100 hover:bg-[var(--bg-hover)]"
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
                  <td className="px-4 py-3 font-mono text-xs tabular-nums">
                    {(() => {
                      const active = node.active_count ?? 0;
                      const max = node.max_concurrency ?? 0;
                      if (max <= 0) {
                        return <span style={{ color: 'var(--text-muted)' }}>{active} / ∞</span>;
                      }
                      const pct = Math.min(100, Math.round((active / max) * 100));
                      const barColor = pct >= 90 ? 'var(--danger)' : pct >= 70 ? 'var(--warning)' : 'var(--success)';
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
                      {node.status === 'online' ? t('nodes.online') : t('nodes.offline')}
                    </Badge>
                  </td>
                  <td className="px-4 py-3 text-xs tabular-nums" style={{ color: 'var(--text-muted)' }}>
                    {formatHeartbeat(node.last_heartbeat, locale)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {/* Refresh spinner overlay */}
        {loading && !initialLoad && (
          <div
            className="absolute inset-0 rounded-[var(--radius-lg)] flex items-center justify-center z-10"
            style={{ background: 'var(--overlay-bg)' }}
          >
            <Loader2 className="animate-spin" size={24} style={{ color: 'var(--accent-primary)' }} />
          </div>
        )}
      </div>
    </div>
  );
}
