import { useCallback, useEffect, useState } from 'react';
import { KeyRound, Lock, Pencil, Plus, Search, Trash2, X } from 'lucide-react';
import { ApiError, envVarApi, type GroupEnvVar } from '../api/client';
import { useAuthStore } from '../store/authStore';
import { toast } from '../store/toastStore';
import PageHeader from '../components/layout/PageHeader';
import Button from '../components/ui/Button';
import Badge from '../components/ui/Badge';
import Input from '../components/ui/Input';

const ENV_KEY_REGEX = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

export default function EnvVarPage() {
  const { activeGroupID, groups } = useAuthStore();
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
      const msg = e instanceof ApiError ? e.message : '加载加密环境变量失败';
      toast.error(msg);
    } finally {
      setLoading(false);
    }
  }, [activeGroupID, keyword]);

  useEffect(() => {
    loadItems();
  }, [loadItems]);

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
        toast.error('变量名必须以字母或下划线开头，仅包含字母、数字和下划线');
        return;
      }
      if (!formValue) {
        toast.error('请输入变量值');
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
        toast.success(formValue ? '加密变量已更新并重新加密' : '变量描述已更新');
      } else {
        await envVarApi.create({
          group_id: activeGroupID || undefined,
          key: trimmedKey,
          value: formValue,
          description: formDesc.trim(),
        });
        toast.success('加密变量已创建');
      }
      setModalOpen(false);
      await loadItems();
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : '保存失败';
      toast.error(msg);
    } finally {
      setSubmitting(false);
    }
  };

  const handleDelete = async (item: GroupEnvVar) => {
    if (!window.confirm(`确认删除加密环境变量 "${item.key}"？引用该变量的脚本节点将无法继续读取。`)) {
      return;
    }
    try {
      await envVarApi.delete(item.id);
      toast.success(`已删除变量 ${item.key}`);
      await loadItems();
    } catch (e) {
      const msg = e instanceof ApiError ? e.message : '删除失败';
      toast.error(msg);
    }
  };

  return (
    <div className="max-w-[1440px] mx-auto px-8 py-7">
      <div className="mb-6">
        <PageHeader
          eyebrow="编排配置"
          title="加密环境变量"
          description="按业务组隔离存储的 AES-256-GCM 加密变量，供本地脚本（script）节点按需声明绑定，永不回显明文"
          bottomBorder
          actions={
            <Button onClick={openCreateModal}>
              <Plus size={14} /> 新建加密变量
            </Button>
          }
        />
      </div>

      {/* Search bar */}
      <div className="flex items-center justify-between gap-3 mb-5">
        <div className="relative w-80">
          <Search
            size={14}
            className="absolute left-3 top-1/2 -translate-y-1/2"
            style={{ color: 'var(--text-muted)' }}
          />
          <input
            type="text"
            value={keyword}
            onChange={(e) => setKeyword(e.target.value)}
            placeholder="按变量名或说明搜索..."
            className="w-full pl-9 pr-3 py-2 text-sm rounded-[var(--radius-md)] border outline-none"
            style={{
              background: 'var(--bg-input)',
              borderColor: 'var(--border-default)',
              color: 'var(--text-primary)',
            }}
          />
        </div>
        <div className="flex items-center gap-2 text-xs" style={{ color: 'var(--text-muted)' }}>
          <Lock size={13} />
          <span>共 {items.length} 个加密变量（日志与报错自动脱敏）</span>
        </div>
      </div>

      {/* Table */}
      <div
        className="rounded-[var(--radius-lg)] overflow-hidden"
        style={{ background: 'var(--bg-secondary)', border: '1px solid var(--border-subtle)' }}
      >
        <table className="w-full text-sm">
          <thead>
            <tr style={{ borderBottom: '1px solid var(--border-subtle)', color: 'var(--text-muted)' }}>
              <th className="text-left font-medium px-4 py-3 text-xs">变量名 (Key)</th>
              <th className="text-left font-medium px-4 py-3 text-xs">业务组</th>
              <th className="text-left font-medium px-4 py-3 text-xs">密文状态</th>
              <th className="text-left font-medium px-4 py-3 text-xs">说明</th>
              <th className="text-left font-medium px-4 py-3 text-xs">更新时间</th>
              <th className="text-right font-medium px-4 py-3 text-xs">操作</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <tr
                key={item.id}
                style={{ borderBottom: '1px solid var(--border-subtle)' }}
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
                <td className="px-4 py-3 text-xs" style={{ color: 'var(--text-muted)' }}>
                  {item.update_time ? new Date(item.update_time).toLocaleString() : '-'}
                </td>
                <td className="px-4 py-3 text-right">
                  <div className="inline-flex items-center gap-1.5">
                    <Button variant="ghost" size="sm" onClick={() => openEditModal(item)}>
                      <Pencil size={13} /> 编辑
                    </Button>
                    <Button variant="ghost" size="sm" onClick={() => handleDelete(item)}>
                      <Trash2 size={13} style={{ color: 'var(--status-error)' }} />
                    </Button>
                  </div>
                </td>
              </tr>
            ))}
            {!loading && items.length === 0 && (
              <tr>
                <td colSpan={6} className="text-center py-14" style={{ color: 'var(--text-muted)' }}>
                  <KeyRound size={32} className="mx-auto mb-2 opacity-40" />
                  <p className="text-sm">暂无加密环境变量</p>
                  <p className="text-xs mt-1">点击右上角“新建加密变量”，创建后可在 script 节点的 envKeys 中按需绑定</p>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>

      {/* Create / Edit Modal */}
      {modalOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4">
          <div
            className="w-full max-w-md rounded-[var(--radius-lg)] p-5 shadow-xl"
            style={{ background: 'var(--bg-secondary)', border: '1px solid var(--border-default)' }}
          >
            <div className="flex items-center justify-between mb-4">
              <h3 className="text-base font-semibold" style={{ color: 'var(--text-primary)' }}>
                {editing ? `编辑加密变量：${editing.key}` : '新建加密环境变量'}
              </h3>
              <button
                onClick={() => setModalOpen(false)}
                className="p-1 rounded hover:opacity-80"
                style={{ color: 'var(--text-muted)' }}
              >
                <X size={16} />
              </button>
            </div>

            <div className="space-y-4">
              <Input
                label="变量名 (Key)"
                type="text"
                value={formKey}
                disabled={Boolean(editing)}
                onChange={(e) => setFormKey(e.target.value)}
                placeholder="例如：OPENAI_API_KEY"
              />
              <Input
                label={editing ? '新变量值（留空则保持原密文不变）' : '变量值（将使用 AES-256-GCM 加密存储）'}
                type="password"
                value={formValue}
                onChange={(e) => setFormValue(e.target.value)}
                placeholder={editing ? '输入新值以轮换密钥，留空不修改' : '输入敏感值或配置值'}
              />
              <Input
                label="说明（可选）"
                type="text"
                value={formDesc}
                onChange={(e) => setFormDesc(e.target.value)}
                placeholder="用途说明，便于团队协作"
              />
            </div>

            <div className="flex justify-end gap-2 mt-6">
              <Button variant="secondary" onClick={() => setModalOpen(false)} disabled={submitting}>
                取消
              </Button>
              <Button onClick={handleSubmit} disabled={submitting}>
                {submitting ? '保存中...' : '保存'}
              </Button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
