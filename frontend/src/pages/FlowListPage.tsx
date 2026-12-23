import { useEffect, useMemo, useRef, useState } from 'react';
import { toast } from '../store/toastStore';
import { Link, useNavigate } from 'react-router-dom';
import {
  ArrowUpDown,
  Download,
  FileJson,
  GitBranch,
  MoreHorizontal,
  Pencil,
  Play,
  Plus,
  Search,
  Trash2,
  Upload,
} from 'lucide-react';
import { useExecutionStore, useFlowStore } from '../store';
import { ApiError, flowApi } from '../api/client';
import {
  exportFlowToJSON,
  parseEdgesJSON,
  parseImportedFlowJSON,
  parseNodesJSON,
} from '../utils/flowSerializer';
import Button from '../components/ui/Button';
import PageHeader from '../components/layout/PageHeader';
import Modal from '../components/ui/Modal';
import Input, { TextArea } from '../components/ui/Input';
import Badge from '../components/ui/Badge';
import { TableSkeleton } from '../components/ui/Skeleton';
import { statusBadgeVariant } from '../utils/stateColor';
import { useI18n, type TranslationKey } from '../i18n';

type StatusFilter = 'all' | 'enabled' | 'disabled';
type SortBy = 'updated' | 'name';

const STATUS_OPTIONS: { value: StatusFilter; labelKey: TranslationKey }[] = [
  { value: 'all', labelKey: 'flows.filter.all' },
  { value: 'enabled', labelKey: 'flows.filter.enabled' },
  { value: 'disabled', labelKey: 'flows.filter.disabled' },
];

export default function FlowListPage() {
  const { flows, total, loading, loadFlows, deleteFlow, createFlow } = useFlowStore();
  const { runFlow } = useExecutionStore();
  const { locale, t } = useI18n();
  const navigate = useNavigate();

  const [searchName, setSearchName] = useState('');
  const [statusFilter, setStatusFilter] = useState<StatusFilter>('all');
  const [sortBy, setSortBy] = useState<SortBy>('updated');
  const [runningId, setRunningId] = useState<string | null>(null);
  const [openMenuId, setOpenMenuId] = useState<string | null>(null);

  const [showCreate, setShowCreate] = useState(false);
  const [newName, setNewName] = useState('');
  const [newDesc, setNewDesc] = useState('');
  const [showImport, setShowImport] = useState(false);
  const [importText, setImportText] = useState('');
  const [importing, setImporting] = useState(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    if (!openMenuId) return;
    const handleOutsideClick = () => setOpenMenuId(null);
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setOpenMenuId(null);
    };
    document.addEventListener('click', handleOutsideClick);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('click', handleOutsideClick);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [openMenuId]);

  const importPreview = useMemo(() => {
    if (!importText.trim()) return { payload: null, error: '' };
    try {
      return { payload: parseImportedFlowJSON(importText), error: '' };
    } catch (e) {
      return { payload: null, error: e instanceof Error ? e.message : t('flows.jsonParseError') };
    }
  }, [importText, t]);

  const displayedFlows = useMemo(() => {
    const filtered = flows.filter((f) => {
      if (statusFilter === 'enabled') return f.status === 1;
      if (statusFilter === 'disabled') return f.status !== 1;
      return true;
    });
    return [...filtered].sort((a, b) => {
      if (sortBy === 'name') {
        return a.name.localeCompare(b.name, locale === 'zh' ? 'zh-CN' : 'en');
      }
      const ta = a.update_time || a.create_time || '';
      const tb = b.update_time || b.create_time || '';
      return tb.localeCompare(ta);
    });
  }, [flows, statusFilter, sortBy, locale]);

  const handleImportFile = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      if (typeof reader.result === 'string') {
        setImportText(reader.result);
      }
    };
    reader.readAsText(file);
    e.target.value = '';
  };

  const handleImportSubmit = async () => {
    if (!importPreview.payload) return;
    setImporting(true);
    try {
      const flow = await createFlow(importPreview.payload);
      toast.success(t('flows.toast.imported', { name: flow.name }));
      setShowImport(false);
      setImportText('');
      navigate(`/flows/${flow.id}`);
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('flows.toast.importFailed');
      toast.error(msg);
    } finally {
      setImporting(false);
    }
  };

  useEffect(() => {
    loadFlows(1, searchName);
  }, [loadFlows, searchName]);

  const handleCreate = async () => {
    if (!newName.trim()) return;
    const defaultNodes = [
      { id: 'start', name: t('flows.defaultNode.start'), type: 'start' as const, protocol: '', config: {}, position: { x: 250, y: 50 } },
      { id: 'end', name: t('flows.defaultNode.end'), type: 'end' as const, protocol: '', config: {}, position: { x: 250, y: 400 } },
    ];
    try {
      await createFlow({ name: newName.trim(), description: newDesc.trim(), nodes: defaultNodes, edges: [] });
      toast.success(t('flows.toast.created', { name: newName.trim() }));
      setShowCreate(false);
      setNewName('');
      setNewDesc('');
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('flows.toast.createFailed');
      toast.error(msg);
    }
  };

  const handleRun = async (id: string, name: string) => {
    setRunningId(id);
    try {
      await runFlow(id);
      toast.success(t('flows.toast.triggered', { name }));
      navigate('/executions');
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('flows.toast.triggerFailed');
      toast.error(msg);
    } finally {
      setRunningId(null);
    }
  };

  const handleExport = async (id: string, name: string) => {
    setOpenMenuId(null);
    try {
      const fullFlow = await flowApi.get(id);
      const content = exportFlowToJSON(
        fullFlow.name,
        fullFlow.description || '',
        parseNodesJSON(fullFlow.nodes_json),
        parseEdgesJSON(fullFlow.edges_json),
      );
      const blob = new Blob([content], { type: 'application/json;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = `${fullFlow.name.replace(/[^\w\u4e00-\u9fa5-]+/g, '_') || fullFlow.id}.json`;
      link.click();
      URL.revokeObjectURL(url);
      toast.success(t('flows.toast.exported', { name: fullFlow.name || name }));
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('flows.toast.exportFailed');
      toast.error(msg);
    }
  };

  const handleDelete = async (id: string, name: string) => {
    setOpenMenuId(null);
    if (!window.confirm(t('flows.confirmDelete', { name }))) {
      return;
    }
    try {
      await deleteFlow(id);
      toast.success(t('flows.toast.deleted', { name }));
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('flows.toast.deleteFailed');
      toast.error(msg);
    }
  };

  const hasFilter = Boolean(searchName.trim()) || statusFilter !== 'all';

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7 space-y-6">
      <PageHeader
        title={t('flows.title')}
        badge={<Badge variant="default" className="tabular-nums">{t('flows.countBadge', { count: total })}</Badge>}
        description={t('flows.description')}
        bottomBorder
        actions={
          <>
            <Button variant="secondary" onClick={() => setShowImport(true)} size="md">
              <Upload size={14} /> {t('flows.importJson')}
            </Button>
            <Button onClick={() => setShowCreate(true)} size="md">
              <Plus size={15} /> {t('flows.create')}
            </Button>
          </>
        }
      />

      {/* Balanced Toolbar: Search on left, Status & Sort controls on right */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="relative w-full sm:max-w-sm">
          <Search
            size={15}
            className="absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none"
            style={{ color: 'var(--text-muted)' }}
          />
          <input
            type="text"
            placeholder={t('flows.searchPlaceholder')}
            value={searchName}
            onChange={(e) => setSearchName(e.target.value)}
            className="w-full h-9 pl-9 pr-3.5 text-xs rounded-[var(--radius-md)] border outline-none transition-colors focus:border-[var(--accent-primary)] focus:ring-2 focus:ring-[var(--accent-primary)]/15"
            style={{
              background: 'var(--bg-secondary)',
              borderColor: 'var(--border-subtle)',
              color: 'var(--text-primary)',
            }}
          />
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          {/* Status Segmented Filter */}
          <div
            className="inline-flex items-center p-0.5 rounded-[var(--radius-md)] gap-0.5"
            style={{
              background: 'var(--bg-tertiary)',
              border: '1px solid var(--border-subtle)',
            }}
          >
            {STATUS_OPTIONS.map((opt) => {
              const active = statusFilter === opt.value;
              return (
                <button
                  key={opt.value}
                  type="button"
                  onClick={() => setStatusFilter(opt.value)}
                  className="h-7 px-2.5 text-xs font-medium rounded-[var(--radius-sm)] transition-colors cursor-pointer"
                  style={{
                    background: active ? 'var(--bg-secondary)' : 'transparent',
                    color: active ? 'var(--text-primary)' : 'var(--text-muted)',
                    boxShadow: active ? 'var(--shadow-sm)' : 'none',
                  }}
                >
                  {t(opt.labelKey)}
                </button>
              );
            })}
          </div>

          {/* Sort Switcher */}
          <div
            className="inline-flex items-center h-8 px-2.5 rounded-[var(--radius-md)] gap-1.5 transition-colors border border-[var(--border-subtle)] focus-within:border-[var(--accent-primary)] focus-within:ring-2 focus-within:ring-[var(--accent-primary)]/15"
            style={{
              background: 'var(--bg-secondary)',
            }}
          >
            <ArrowUpDown size={13} style={{ color: 'var(--text-muted)' }} />
            <select
              aria-label={t('flows.sort.aria')}
              value={sortBy}
              onChange={(e) => setSortBy(e.target.value as SortBy)}
              className="text-xs bg-transparent outline-none cursor-pointer"
              style={{ color: 'var(--text-secondary)' }}
            >
              <option value="updated">{t('flows.sort.updated')}</option>
              <option value="name">{t('flows.sort.name')}</option>
            </select>
          </div>
        </div>
      </div>

      {/* Structured Flow Table */}
      {loading ? (
        <TableSkeleton rows={5} />
      ) : displayedFlows.length === 0 ? (
        <div className="surface-card px-6 py-14 text-center space-y-4">
          <div
            className="w-11 h-11 rounded-[var(--radius-lg)] flex items-center justify-center mx-auto"
            style={{ background: 'var(--accent-subtle)', color: 'var(--accent-primary)' }}
          >
            <GitBranch size={20} />
          </div>
          <div className="space-y-1">
            <p className="text-sm font-medium" style={{ color: 'var(--text-primary)' }}>
              {hasFilter ? t('flows.empty.filteredTitle') : t('flows.empty.title')}
            </p>
            <p className="text-xs max-w-[42ch] mx-auto" style={{ color: 'var(--text-muted)' }}>
              {hasFilter ? t('flows.empty.filteredDesc') : t('flows.empty.desc')}
            </p>
          </div>
          {hasFilter ? (
            <Button
              variant="secondary"
              size="sm"
              onClick={() => {
                setSearchName('');
                setStatusFilter('all');
              }}
            >
              {t('flows.empty.resetFilter')}
            </Button>
          ) : (
            <div className="flex items-center justify-center gap-2.5 pt-1">
              <Button variant="secondary" size="sm" onClick={() => setShowImport(true)}>
                <Upload size={13} /> {t('flows.importJson')}
              </Button>
              <Button size="sm" onClick={() => setShowCreate(true)}>
                <Plus size={14} /> {t('flows.create')}
              </Button>
            </div>
          )}
        </div>
      ) : (
        <div className="surface-card">
          {/* Table Header */}
          <div
            className="hidden sm:grid sm:grid-cols-[minmax(0,1fr)_80px_110px_140px] gap-4 px-5 py-2.5 text-xs font-medium rounded-t-[var(--radius-lg)]"
            style={{
              background: 'var(--bg-primary)',
              borderBottom: '1px solid var(--border-subtle)',
              color: 'var(--text-muted)',
            }}
          >
            <div>{t('flows.col.nameDesc')}</div>
            <div>{t('flows.col.version')}</div>
            <div>{t('flows.col.status')}</div>
            <div className="text-right">{t('flows.col.actions')}</div>
          </div>

          {/* Table Rows */}
          <div className="divide-y" style={{ borderColor: 'var(--border-subtle)' }}>
            {displayedFlows.map((flow) => {
              const isEnabled = flow.status === 1;
              const isRunning = runningId === flow.id;
              const menuOpen = openMenuId === flow.id;

              return (
                <div
                  key={flow.id}
                  onClick={() => navigate(`/flows/${flow.id}`)}
                  className="group grid grid-cols-1 sm:grid-cols-[minmax(0,1fr)_80px_110px_140px] gap-3 sm:gap-4 items-center px-5 py-3.5 cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
                  style={{ borderColor: 'var(--border-subtle)' }}
                >
                  {/* Name & Description */}
                  <div className="flex items-start gap-3 min-w-0">
                    <div
                      className="w-8 h-8 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0 mt-0.5"
                      style={{ background: 'var(--accent-subtle)', color: 'var(--accent-primary)' }}
                    >
                      <GitBranch size={15} />
                    </div>
                    <div className="min-w-0 flex-1">
                      <Link
                        to={`/flows/${flow.id}`}
                        onClick={(e) => e.stopPropagation()}
                        className="block text-sm font-semibold truncate group-hover:text-[var(--accent-primary)] transition-colors rounded-xs"
                        style={{ color: 'var(--text-primary)' }}
                        title={flow.name}
                      >
                        {flow.name}
                      </Link>
                      <p
                        className="text-xs mt-0.5 line-clamp-2 leading-relaxed"
                        style={{ color: 'var(--text-muted)' }}
                        title={flow.description || undefined}
                      >
                        {flow.description || t('flows.noDesc')}
                      </p>
                    </div>
                  </div>

                  {/* Version */}
                  <div className="flex items-center">
                    <span
                      className="text-xs font-mono tabular-nums px-1.5 py-0.5 rounded-[var(--radius-sm)]"
                      style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                    >
                      v{flow.version}
                    </span>
                  </div>

                  {/* Status */}
                  <div>
                    <Badge variant={statusBadgeVariant(flow.status)} dot>
                      {isEnabled ? t('flows.status.enabled') : t('flows.status.disabled')}
                    </Badge>
                  </div>

                  {/* Always-visible Actions */}
                  <div
                    className="flex items-center sm:justify-end gap-1.5"
                    onClick={(e) => e.stopPropagation()}
                  >
                    <button
                      type="button"
                      onClick={() => navigate(`/flows/${flow.id}`)}
                      className="icon-btn w-8 h-8 hover:text-[var(--text-primary)]"
                      title={t('flows.action.edit')}
                      aria-label={`${t('flows.action.edit')} ${flow.name}`}
                    >
                      <Pencil size={15} />
                    </button>

                    <button
                      type="button"
                      disabled={!isEnabled || isRunning}
                      onClick={() => handleRun(flow.id, flow.name)}
                      className="icon-btn w-8 h-8 hover:text-[var(--accent-primary)] disabled:opacity-40 disabled:cursor-not-allowed"
                      title={isEnabled ? t('flows.action.run') : t('flows.action.runDisabled')}
                      aria-label={`${t('flows.action.run')} ${flow.name}`}
                    >
                      <Play size={15} className={isRunning ? 'animate-pulse' : undefined} />
                    </button>

                    <div className="relative">
                      <button
                        type="button"
                        onClick={(e) => {
                          e.stopPropagation();
                          setOpenMenuId(menuOpen ? null : flow.id);
                        }}
                        className="icon-btn w-8 h-8 hover:text-[var(--text-primary)]"
                        title={t('flows.action.more')}
                        aria-label={`${t('flows.action.more')} ${flow.name}`}
                        aria-haspopup="menu"
                        aria-expanded={menuOpen}
                      >
                        <MoreHorizontal size={15} />
                      </button>

                      {menuOpen && (
                        <div
                          role="menu"
                          className="absolute right-0 top-full mt-1 w-36 py-1 rounded-[var(--radius-md)] z-30"
                          style={{
                            background: 'var(--bg-elevated)',
                            border: '1px solid var(--border-default)',
                            boxShadow: 'var(--shadow-md)',
                          }}
                          onClick={(e) => e.stopPropagation()}
                        >
                          <button
                            type="button"
                            role="menuitem"
                            onClick={() => handleExport(flow.id, flow.name)}
                            className="w-full flex items-center gap-2 px-3 py-2 text-xs cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
                            style={{ color: 'var(--text-primary)' }}
                          >
                            <Download size={13} style={{ color: 'var(--text-muted)' }} />
                            <span>{t('flows.action.exportJson')}</span>
                          </button>
                          <div className="my-1 h-px" style={{ background: 'var(--border-subtle)' }} />
                          <button
                            type="button"
                            role="menuitem"
                            onClick={() => handleDelete(flow.id, flow.name)}
                            className="w-full flex items-center gap-2 px-3 py-2 text-xs cursor-pointer transition-colors hover:bg-[var(--danger-subtle)]"
                            style={{ color: 'var(--danger)' }}
                          >
                            <Trash2 size={13} />
                            <span>{t('flows.action.delete')}</span>
                          </button>
                        </div>
                      )}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>

          {/* Subtle Table Footer */}
          <div
            className="px-5 py-2.5 text-xs rounded-b-[var(--radius-lg)] flex items-center justify-between tabular-nums"
            style={{
              borderTop: '1px solid var(--border-subtle)',
              background: 'var(--bg-secondary)',
              color: 'var(--text-muted)',
            }}
          >
            <span>
              {statusFilter === 'all'
                ? t('flows.footer.total', { total })
                : t('flows.footer.filtered', { shown: displayedFlows.length, total })}
            </span>
          </div>
        </div>
      )}

      {/* Create Modal */}
      <Modal
        open={showCreate}
        onClose={() => setShowCreate(false)}
        title={t('flows.modal.createTitle')}
        footer={
          <>
            <Button variant="secondary" onClick={() => setShowCreate(false)}>{t('common.cancel')}</Button>
            <Button onClick={handleCreate} disabled={!newName.trim()}>{t('flows.modal.createSubmit')}</Button>
          </>
        }
      >
        <div className="space-y-4">
          <Input
            label={t('flows.modal.nameLabel')}
            placeholder={t('flows.modal.namePlaceholder')}
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            autoFocus
          />
          <div className="flex flex-col gap-1.5">
            <label className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
              {t('flows.modal.descLabel')}
            </label>
            <textarea
              placeholder={t('flows.modal.descPlaceholder')}
              value={newDesc}
              onChange={(e) => setNewDesc(e.target.value)}
              rows={3}
              className="w-full px-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none transition-colors resize-none focus:border-[var(--accent-primary)] focus:ring-2 focus:ring-[var(--accent-primary)]/15"
              style={{
                background: 'var(--bg-input)',
                borderColor: 'var(--border-default)',
                color: 'var(--text-primary)',
              }}
            />
          </div>
        </div>
      </Modal>

      {/* Import JSON Modal */}
      <Modal
        open={showImport}
        onClose={() => { setShowImport(false); setImportText(''); }}
        title={t('flows.modal.importTitle')}
        width={600}
        footer={
          <>
            <Button variant="secondary" onClick={() => { setShowImport(false); setImportText(''); }}>
              {t('common.cancel')}
            </Button>
            <Button
              onClick={handleImportSubmit}
              disabled={!importPreview.payload}
              loading={importing}
            >
              <Upload size={14} /> {importing ? t('flows.modal.importing') : t('flows.modal.importSubmit')}
            </Button>
          </>
        }
      >
        <div className="space-y-4">
          <div className="flex items-center justify-between gap-3">
            <span className="text-xs" style={{ color: 'var(--text-secondary)' }}>
              {t('flows.modal.importHint')}
            </span>
            <input
              ref={fileInputRef}
              type="file"
              accept=".json,application/json"
              onChange={handleImportFile}
              className="hidden"
            />
            <Button
              variant="secondary"
              size="sm"
              onClick={() => fileInputRef.current?.click()}
            >
              <FileJson size={14} /> {t('flows.modal.chooseFile')}
            </Button>
          </div>

          <TextArea
            label={t('flows.modal.jsonLabel')}
            value={importText}
            onChange={(e) => setImportText(e.target.value)}
            rows={12}
            placeholder={`{\n  "name": "demo-pipeline",\n  "description": "...",\n  "nodes": [...],\n  "edges": [...]\n}`}
            error={importPreview.error || undefined}
          />

          {importPreview.payload && (
            <div
              className="flex items-center justify-between px-3 py-2 rounded-[var(--radius-md)] text-xs"
              style={{ background: 'var(--success-subtle)', color: 'var(--success)' }}
            >
              <span className="font-medium truncate">
                {t('flows.modal.jsonValid', { name: importPreview.payload.name })}
              </span>
              <span className="shrink-0 ml-3 font-mono tabular-nums">
                {t('flows.modal.jsonStats', {
                  nodes: importPreview.payload.nodes.length,
                  edges: importPreview.payload.edges.length,
                })}
              </span>
            </div>
          )}
        </div>
      </Modal>
    </div>
  );
}
