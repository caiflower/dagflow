import { useCallback, useEffect, useState } from 'react';
import { KeyRound, Lock, Pencil, Plus, Search, Trash2, X } from 'lucide-react';
import { ApiError, envVarApi, type GroupEnvVar } from '../api/client';
import { useAuthStore } from '../store/authStore';
import { toast } from '../store/toastStore';
import PageHeader from '../components/layout/PageHeader';
import Button from '../components/ui/Button';
import Badge from '../components/ui/Badge';
import Input from '../components/ui/Input';
import { translate, useI18n, useI18nStore } from '../i18n';

const ENV_KEY_REGEX = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

export default function EnvVarPage() {
  const { activeGroupID, groups } = useAuthStore();
  const { locale, t } = useI18n();
  const [items, setItems] = useState<GroupEnvVar[]>([]);
  const [loading, setLoading] = useState(false);
  const [keyword, setKeyword] = useState('');

  const [modalOpen, setModalOpen] = useState(false);
  const [editing, setEditing] = useState<GroupEnvVar | null>(null);
  const [formKey, setFormKey] = useState('');
  const [formValue, setFormValue] = useState('');
  const [formDesc, setFormDesc] = useState('');
  const [submitting, setSubmitting] = useState(false);

  const loadItems = useCallback(async () => {
    setLoading(true);
    try {
      const list = await envVarApi.list({
        group_id: activeGroupID || undefined,
        keyword: keyword.trim() || undefined,
      });
      setItems(list);
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : translate(useI18nStore.getState().locale, 'envVars.toast.loadFailed');
      toast.error(msg);
    } finally {
      setLoading(false);
    }
  }, [activeGroupID, keyword]);

  useEffect(() => {
    let active = true;
    envVarApi
      .list({
        group_id: activeGroupID || undefined,
        keyword: keyword.trim() || undefined,
      })
      .then((list) => {
        if (active) setItems(list);
      })
      .catch((e) => {
        if (!active) return;
        const msg = e instanceof ApiError ? e.message : translate(useI18nStore.getState().locale, 'envVars.toast.loadFailed');
        toast.error(msg);
      });
    return () => {
      active = false;
    };
  }, [activeGroupID, keyword]);

  useEffect(() => {
    if (!modalOpen) return;
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setModalOpen(false);
    };
    document.addEventListener('keydown', handleKeyDown);
    return () => document.removeEventListener('keydown', handleKeyDown);
  }, [modalOpen]);

  const groupNameMap = new Map(groups.map((g) => [g.id, g.name]));

  const openCreateModal = () => {
    setEditing(null);
    setFormKey('');
    setFormValue('');
    setFormDesc('');
    setModalOpen(true);
  };

  const openEditModal = (item: GroupEnvVar) => {
    setEditing(item);
    setFormKey(item.key);
    setFormValue('');
    setFormDesc(item.description || '');
    setModalOpen(true);
  };

  const handleSubmit = async () => {
    const trimmedKey = formKey.trim();
    if (!editing) {
      if (!ENV_KEY_REGEX.test(trimmedKey)) {
        toast.error(t('envVars.toast.invalidKey'));
        return;
      }
      if (!formValue) {
        toast.error(t('envVars.toast.valueRequired'));
        return;
      }
    }

    setSubmitting(true);
    try {
      if (editing) {
        await envVarApi.update(editing.id, {
          description: formDesc.trim(),
          ...(formValue ? { value: formValue } : {}),
        });
        toast.success(formValue ? t('envVars.toast.updated') : t('envVars.toast.descUpdated'));
      } else {
        await envVarApi.create({
          group_id: activeGroupID || undefined,
          key: trimmedKey,
          value: formValue,
          description: formDesc.trim(),
        });
        toast.success(t('envVars.toast.created'));
      }
      setModalOpen(false);
      await loadItems();
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('envVars.toast.saveFailed');
      toast.error(msg);
    } finally {
      setSubmitting(false);
    }
  };

  const handleDelete = async (item: GroupEnvVar) => {
    if (!window.confirm(t('envVars.confirmDelete', { key: item.key }))) {
      return;
    }
    try {
      await envVarApi.delete(item.id);
      toast.success(t('envVars.toast.deleted', { key: item.key }));
      await loadItems();
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : t('envVars.toast.deleteFailed');
      toast.error(msg);
    }
  };

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7 space-y-6">
      <PageHeader
        title={t('envVars.title')}
        description={t('envVars.description')}
        bottomBorder
        actions={
          <Button onClick={openCreateModal}>
            <Plus size={14} /> {t('envVars.create')}
          </Button>
        }
      />

      {/* Search bar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="relative w-full sm:w-80">
          <Search
            size={14}
            className="absolute left-3 top-1/2 -translate-y-1/2"
            style={{ color: 'var(--text-muted)' }}
          />
          <input
            type="text"
            value={keyword}
            onChange={(e) => setKeyword(e.target.value)}
            placeholder={t('envVars.searchPlaceholder')}
            className="w-full pl-9 pr-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none transition-colors focus:border-[var(--accent-primary)] focus:ring-2 focus:ring-[var(--accent-primary)]/15"
            style={{
              background: 'var(--bg-input)',
              borderColor: 'var(--border-default)',
              color: 'var(--text-primary)',
            }}
          />
        </div>
        <div className="flex items-center gap-2 text-xs tabular-nums" style={{ color: 'var(--text-muted)' }}>
          <Lock size={13} />
          <span>{t('envVars.totalCount', { count: items.length })}</span>
        </div>
      </div>

      {/* Table */}
      <div className="surface-card overflow-x-auto">
        <table className="w-full text-sm">
          <thead>
            <tr style={{ borderBottom: '1px solid var(--border-subtle)', background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}>
              <th className="text-left font-medium px-4 py-3 text-xs">{t('envVars.col.key')}</th>
              <th className="text-left font-medium px-4 py-3 text-xs">{t('envVars.col.group')}</th>
              <th className="text-left font-medium px-4 py-3 text-xs">{t('envVars.col.value')}</th>
              <th className="text-left font-medium px-4 py-3 text-xs">{t('envVars.col.desc')}</th>
              <th className="text-left font-medium px-4 py-3 text-xs">{t('envVars.col.updatedAt')}</th>
              <th className="text-right font-medium px-4 py-3 text-xs">{t('envVars.col.actions')}</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <tr
                key={item.id}
                style={{ borderBottom: '1px solid var(--border-subtle)' }}
                className="transition-colors hover:bg-[var(--bg-hover)]"
              >
                <td className="px-4 py-3 font-mono font-medium" style={{ color: 'var(--text-primary)' }}>
                  <div className="flex items-center gap-2">
                    <KeyRound size={14} style={{ color: 'var(--accent-primary)' }} />
                    <span>{item.key}</span>
                  </div>
                </td>
                <td className="px-4 py-3">
                  <Badge variant="subtle">{groupNameMap.get(item.group_id) || item.group_id}</Badge>
                </td>
                <td className="px-4 py-3 font-mono text-xs" style={{ color: 'var(--text-muted)' }}>
                  {item.masked_value}
                </td>
                <td className="px-4 py-3 text-xs max-w-xs truncate" style={{ color: 'var(--text-secondary)' }}>
                  {item.description || '-'}
                </td>
                <td className="px-4 py-3 text-xs tabular-nums" style={{ color: 'var(--text-muted)' }}>
                  {item.update_time ? new Date(item.update_time).toLocaleString(locale === 'zh' ? 'zh-CN' : 'en-US') : '-'}
                </td>
                <td className="px-4 py-3 text-right">
                  <div className="inline-flex items-center gap-1.5">
                    <Button variant="ghost" size="sm" onClick={() => openEditModal(item)}>
                      <Pencil size={13} /> {t('common.edit')}
                    </Button>
                    <button
                      type="button"
                      onClick={() => handleDelete(item)}
                      className="icon-btn icon-btn-danger w-8 h-8"
                      title={t('common.delete')}
                      aria-label={`${t('common.delete')} ${item.key}`}
                    >
                      <Trash2 size={14} />
                    </button>
                  </div>
                </td>
              </tr>
            ))}
            {!loading && items.length === 0 && (
              <tr>
                <td colSpan={6} className="text-center py-14" style={{ color: 'var(--text-muted)' }}>
                  <KeyRound size={32} className="mx-auto mb-2 opacity-40" />
                  <p className="text-sm">{t('envVars.empty.title')}</p>
                  <p className="text-xs mt-1">{t('envVars.empty.desc')}</p>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>

      {/* Create / Edit Modal */}
      {modalOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center p-4" style={{ background: 'var(--overlay-bg)' }}>
          <div
            className="w-full max-w-md rounded-[var(--radius-lg)] p-5"
            style={{ background: 'var(--bg-elevated)', border: '1px solid var(--border-default)', boxShadow: 'var(--shadow-lg)' }}
          >
            <div className="flex items-center justify-between mb-4">
              <h3 className="text-base font-semibold" style={{ color: 'var(--text-primary)' }}>
                {editing ? t('envVars.modal.editTitle', { key: editing.key }) : t('envVars.modal.createTitle')}
              </h3>
              <button
                type="button"
                onClick={() => setModalOpen(false)}
                className="icon-btn p-1"
                aria-label={t('common.closeModal')}
              >
                <X size={16} />
              </button>
            </div>

            <div className="space-y-4">
              <Input
                label={t('envVars.col.key')}
                type="text"
                value={formKey}
                disabled={Boolean(editing)}
                onChange={(e) => setFormKey(e.target.value)}
                placeholder={t('envVars.modal.keyPlaceholder')}
              />
              <Input
                label={editing ? t('envVars.modal.newValueLabel') : t('envVars.modal.valueLabel')}
                type="password"
                value={formValue}
                onChange={(e) => setFormValue(e.target.value)}
                placeholder={editing ? t('envVars.modal.newValuePlaceholder') : t('envVars.modal.valuePlaceholder')}
              />
              <Input
                label={t('envVars.modal.descLabel')}
                type="text"
                value={formDesc}
                onChange={(e) => setFormDesc(e.target.value)}
                placeholder={t('envVars.modal.descPlaceholder')}
              />
            </div>

            <div className="flex justify-end gap-2 mt-6">
              <Button variant="secondary" onClick={() => setModalOpen(false)} disabled={submitting}>
                {t('common.cancel')}
              </Button>
              <Button onClick={handleSubmit} disabled={submitting}>
                {submitting ? t('common.saving') : t('common.save')}
              </Button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
