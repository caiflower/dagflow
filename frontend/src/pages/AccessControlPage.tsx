import { useCallback, useEffect, useState } from 'react';
import {
  Check,
  Copy,
  Cpu,
  KeyRound,
  Layers,
  Plus,
  Shield,
  ShieldCheck,
  SlidersHorizontal,
  Trash2,
  UserCog,
  Users,
  X,
} from 'lucide-react';
import {
  authApi,
  type AccessKeyItem,
  type CreateAccessKeyResponse,
  type GroupItem,
  type RoleItem,
  type UserItem,
} from '../api/auth';
import { useToastStore } from '../store/toastStore';
import { useAuthStore } from '../store/authStore';
import PageHeader from '../components/layout/PageHeader';
import { useI18n } from '../i18n';
import Button from '../components/ui/Button';
import Badge from '../components/ui/Badge';

const MENU_OPTIONS = [
  { key: 'flows', label: 'Flows 编排' },
  { key: 'executions', label: '执行记录' },
  { key: 'monitor', label: '监控中心' },
  { key: 'nodes', label: '节点管理' },
  { key: 'protocols', label: '协议注册' },
  { key: 'env_vars', label: '环境变量' },
];

const WORKER_MINIMAL_SCOPES = ['worker:register', 'execution:run', 'execution:read'];

const SCOPE_OPTIONS = [
  { key: 'worker:register', label: 'Worker 节点', desc: '节点注册、心跳与查询' },
  { key: 'execution:run', label: '执行触发', desc: '运行、重试与取消任务' },
  { key: 'execution:read', label: '执行查询', desc: '查看执行列表与详情' },
  { key: 'flow:read', label: 'Flow 只读', desc: '查看与校验 Flow 拓扑' },
  { key: 'flow:write', label: 'Flow 写操作', desc: '创建、修改与删除 Flow' },
  { key: 'protocol:read', label: '协议只读', desc: '查看协议配置列表' },
  { key: 'monitor:read', label: '监控只读', desc: '查询任务与节点监控指标' },
  { key: 'env:read', label: '环境变量只读', desc: '查看业务组变量列表' },
  { key: 'env:write', label: '环境变量写操作', desc: '创建、更新与删除业务组变量' },
];

const SCOPE_LABEL_MAP: Record<string, string> = {
  '*': '全量权限 (*)',
  'worker:register': 'worker:register',
  'execution:run': 'execution:run',
  'execution:read': 'execution:read',
  'flow:read': 'flow:read',
  'flow:write': 'flow:write',
  'protocol:read': 'protocol:read',
  'monitor:read': 'monitor:read',
  'env:read': 'env:read',
  'env:write': 'env:write',
};

type TabKey = 'groups' | 'roles' | 'users' | 'access-keys';
type ScopePresetMode = 'worker_minimal' | 'full' | 'custom';

export default function AccessControlPage() {
  const { t } = useI18n();
  const addToast = useToastStore((s) => s.addToast);
  const [tab, setTab] = useState<TabKey>('groups');

  const [groups, setGroups] = useState<GroupItem[]>([]);
  const [roles, setRoles] = useState<RoleItem[]>([]);
  const [users, setUsers] = useState<UserItem[]>([]);
  const [accessKeys, setAccessKeys] = useState<AccessKeyItem[]>([]);
  const [loading, setLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  // Create Group form
  const [newGroupCode, setNewGroupCode] = useState('');
  const [newGroupName, setNewGroupName] = useState('');
  const [newGroupDesc, setNewGroupDesc] = useState('');

  // Create Role form
  const [newRoleGroupID, setNewRoleGroupID] = useState('');
  const [newRoleCode, setNewRoleCode] = useState('');
  const [newRoleName, setNewRoleName] = useState('');
  const [newRoleDesc, setNewRoleDesc] = useState('');
  const [newRoleMenus, setNewRoleMenus] = useState<string[]>(['flows', 'executions']);

  // Create Access Key form
  const [newAKName, setNewAKName] = useState('');
  const [newAKGroupID, setNewAKGroupID] = useState('default');
  const [scopeMode, setScopeMode] = useState<ScopePresetMode>('worker_minimal');
  const [customScopes, setCustomScopes] = useState<string[]>([...WORKER_MINIMAL_SCOPES]);
  const [createdAK, setCreatedAK] = useState<CreateAccessKeyResponse | null>(null);

  const resolvedScopes =
    scopeMode === 'worker_minimal'
      ? WORKER_MINIMAL_SCOPES
      : scopeMode === 'full'
        ? ['*']
        : customScopes;

  const loadAll = useCallback(async () => {
    setLoading(true);
    try {
      const [gList, rList, uList, akList] = await Promise.all([
        authApi.listGroups(),
        authApi.listRoles(),
        authApi.listUsers(),
        authApi.listAccessKeys(),
      ]);
      setGroups(gList);
      setRoles(rList);
      setUsers(uList);
      setAccessKeys(akList);
      setNewAKGroupID((prev) => (gList.length > 0 && !gList.some((g) => g.id === prev) ? gList[0].id : prev));
      setNewRoleGroupID((prev) => (prev && !gList.some((g) => g.id === prev) ? '' : prev));
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '加载权限数据失败');
    } finally {
      setLoading(false);
    }
  }, [addToast]);

  useEffect(() => {
    loadAll();
  }, [loadAll]);

  const toggleMenuInList = (list: string[], key: string) =>
    list.includes(key) ? list.filter((k) => k !== key) : [...list, key];

  const availableRolesForGroup = (groupID: string) =>
    roles.filter((r) => r.status === 1 && (r.groupID === '' || r.groupID === groupID));

  const defaultRoleIDForGroup = (groupID: string) => {
    const candidates = availableRolesForGroup(groupID);
    const rd = candidates.find((r) => r.id === 'role_rd');
    return rd?.id || candidates[0]?.id || 'role_rd';
  };

  // --- Group Handlers ---
  const handleCreateGroup = async () => {
    if (submitting) return;
    if (!newGroupCode.trim() || !newGroupName.trim()) {
      addToast('error', '组编码和组名称不能为空');
      return;
    }
    setSubmitting(true);
    try {
      await authApi.createGroup({
        code: newGroupCode.trim(),
        name: newGroupName.trim(),
        description: newGroupDesc.trim(),
      });
      setNewGroupCode('');
      setNewGroupName('');
      setNewGroupDesc('');
      addToast('success', '业务组创建成功');
      await Promise.all([loadAll(), useAuthStore.getState().refreshMe()]);
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '创建业务组失败');
    } finally {
      setSubmitting(false);
    }
  };

  const handleDeleteGroup = async (g: GroupItem) => {
    if (submitting) return;
    if (!window.confirm(`确认删除业务组「${g.name}」吗？该组的私有角色与 AK/SK 凭证将同时被清理。`)) {
      return;
    }
    setSubmitting(true);
    try {
      await authApi.deleteGroup(g.id);
      addToast('success', `已删除组「${g.name}」`);
      await Promise.all([loadAll(), useAuthStore.getState().refreshMe()]);
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '删除业务组失败');
    } finally {
      setSubmitting(false);
    }
  };

  // --- Role Handlers ---
  const handleCreateRole = async () => {
    if (!newRoleCode.trim() || !newRoleName.trim()) {
      addToast('error', '角色编码和角色名称不能为空');
      return;
    }
    try {
      await authApi.createRole({
        groupID: newRoleGroupID,
        code: newRoleCode.trim(),
        name: newRoleName.trim(),
        description: newRoleDesc.trim(),
        menus: newRoleMenus,
      });
      setNewRoleCode('');
      setNewRoleName('');
      setNewRoleDesc('');
      addToast('success', '角色创建成功');
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '创建角色失败');
    }
  };

  const handleToggleRoleMenu = async (r: RoleItem, menuKey: string) => {
    const nextMenus = toggleMenuInList(r.menus || [], menuKey);
    try {
      await authApi.updateRole(r.id, {
        name: r.name,
        description: r.description,
        menus: nextMenus,
      });
      setRoles((prev) => prev.map((item) => (item.id === r.id ? { ...item, menus: nextMenus } : item)));
      addToast('success', `已更新角色「${r.name}」的菜单权限`);
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '更新角色菜单失败');
    }
  };

  const handleDeleteRole = async (r: RoleItem) => {
    if (!window.confirm(`确认删除角色「${r.name}」吗？`)) {
      return;
    }
    try {
      await authApi.deleteRole(r.id);
      addToast('success', `已删除角色「${r.name}」`);
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '删除角色失败');
    }
  };

  // --- User Handlers ---
  const handleToggleUserGroup = async (u: UserItem, groupID: string) => {
    const exists = (u.groups || []).some((g) => g.groupID === groupID);
    const nextGroups = exists
      ? u.groups.filter((g) => g.groupID !== groupID)
      : [...(u.groups || []), { groupID, roleID: defaultRoleIDForGroup(groupID) }];
    try {
      await authApi.setUserGroups(
        u.id,
        nextGroups.map((g) => ({ groupID: g.groupID, roleID: g.roleID })),
      );
      addToast('success', `已更新用户「${u.username}」的业务组`);
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '更新用户组失败');
    }
  };

  const handleChangeUserGroupRole = async (u: UserItem, groupID: string, roleID: string) => {
    const nextGroups = (u.groups || []).map((g) =>
      g.groupID === groupID ? { groupID: g.groupID, roleID } : { groupID: g.groupID, roleID: g.roleID },
    );
    try {
      await authApi.setUserGroups(u.id, nextGroups);
      addToast('success', `已更新用户「${u.username}」的组内角色`);
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '更新组内角色失败');
    }
  };

  const handleToggleUserStatus = async (u: UserItem) => {
    const nextStatus = u.status === 1 ? 0 : 1;
    try {
      await authApi.updateUserStatus(u.id, nextStatus);
      addToast('success', nextStatus === 1 ? '已启用用户' : '已禁用用户');
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '更新用户状态失败');
    }
  };

  // --- Access Key Handlers ---
  const handleCreateAccessKey = async () => {
    if (submitting) return;
    if (!newAKName.trim() || !newAKGroupID) {
      addToast('error', '凭证名称与所属组不能为空');
      return;
    }
    if (resolvedScopes.length === 0) {
      addToast('error', '请至少选择一项权限范围（Scope）');
      return;
    }
    setSubmitting(true);
    try {
      const res = await authApi.createAccessKey({
        name: newAKName.trim(),
        groupID: newAKGroupID,
        scopes: resolvedScopes,
      });
      setCreatedAK(res);
      setNewAKName('');
      addToast('success', 'AK/SK 创建成功，请立即保存 SecretKey');
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '创建 AK/SK 失败');
    } finally {
      setSubmitting(false);
    }
  };

  const toggleCustomScope = (scopeKey: string) => {
    setCustomScopes((prev) =>
      prev.includes(scopeKey) ? prev.filter((s) => s !== scopeKey) : [...prev, scopeKey],
    );
  };

  const handleToggleAKStatus = async (ak: AccessKeyItem) => {
    const nextStatus = ak.status === 1 ? 0 : 1;
    try {
      await authApi.updateAccessKeyStatus(ak.id, nextStatus);
      addToast('success', nextStatus === 1 ? '凭证已启用' : '凭证已禁用');
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '更新凭证状态失败');
    }
  };

  const handleDeleteAK = async (ak: AccessKeyItem) => {
    if (!window.confirm(`确认永久删除凭证「${ak.name}」(${ak.accessKey}) 吗？`)) {
      return;
    }
    try {
      await authApi.deleteAccessKey(ak.id);
      addToast('success', '凭证已删除');
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '删除凭证失败');
    }
  };

  const copyText = (text: string, label: string) => {
    navigator.clipboard
      .writeText(text)
      .then(() => addToast('success', `已复制 ${label}`))
      .catch(() => addToast('error', `复制 ${label} 失败，请手动复制`));
  };

  const groupNameByID = (id: string) => groups.find((g) => g.id === id)?.name || id;

  const inputStyle = {
    background: 'var(--bg-input)',
    color: 'var(--text-primary)',
    border: '1px solid var(--border-default)',
  };

  return (
    <div className="max-w-[1440px] mx-auto px-8 py-7 space-y-6">
      <PageHeader
        title={t('accessControl.title')}
        description={t('accessControl.description')}
      />

      {/* Tier 2: Underline Tabs */}
      <div
        className="flex items-center gap-7"
        style={{ borderBottom: '1px solid var(--border-subtle)' }}
      >
        {[
          { key: 'groups' as TabKey, label: '业务组', count: groups.length, icon: Layers },
          { key: 'roles' as TabKey, label: '角色管理', count: roles.length, icon: UserCog },
          { key: 'users' as TabKey, label: '用户管理', count: users.length, icon: Users },
          { key: 'access-keys' as TabKey, label: 'AK/SK 凭证', count: accessKeys.length, icon: KeyRound },
        ].map(({ key, label, count, icon: Icon }) => {
          const active = tab === key;
          return (
            <button
              key={key}
              type="button"
              onClick={() => setTab(key)}
              className="inline-flex items-center gap-2 pb-3 pt-1 text-[13px] cursor-pointer transition-colors relative -mb-px"
              style={{
                color: active ? 'var(--text-primary)' : 'var(--text-muted)',
                fontWeight: active ? 600 : 500,
                borderBottom: `2px solid ${active ? 'var(--accent-primary)' : 'transparent'}`,
              }}
            >
              <Icon size={14} style={{ color: active ? 'var(--accent-primary)' : 'var(--text-muted)' }} />
              <span>{label}</span>
              <span
                className="px-1.5 py-0.5 rounded-md text-[11px] font-mono leading-none"
                style={{
                  background: active ? 'var(--accent-subtle)' : 'var(--bg-tertiary)',
                  color: active ? 'var(--accent-primary)' : 'var(--text-muted)',
                }}
              >
                {count}
              </span>
            </button>
          );
        })}
      </div>

      {loading && (
        <div className="text-xs" style={{ color: 'var(--text-muted)' }}>
          正在同步权限数据...
        </div>
      )}

      {/* ==================== Tab 1: Groups (Pure Data Isolation) ==================== */}
      {tab === 'groups' && (
        <div className="space-y-6">
          <div
            className="rounded-xl p-5 space-y-4"
            style={{ background: 'var(--bg-sidebar)', border: '1px solid var(--border-subtle)' }}
          >
            <div>
              <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
                新建业务组
              </h2>
              <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                每个业务组是独立的数据隔离空间（Flow、执行记录与 RemoteFunc Worker 互不可见）
              </p>
            </div>

            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  组编码 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newGroupCode}
                  onChange={(e) => setNewGroupCode(e.target.value)}
                  placeholder="例如 billing"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  组名称 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newGroupName}
                  onChange={(e) => setNewGroupName(e.target.value)}
                  placeholder="例如 计费团队"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  备注描述
                </label>
                <input
                  value={newGroupDesc}
                  onChange={(e) => setNewGroupDesc(e.target.value)}
                  placeholder="可选，描述该组职责"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
            </div>

            <div className="flex justify-end pt-2" style={{ borderTop: '1px solid var(--border-subtle)' }}>
              <Button size="md" onClick={handleCreateGroup}>
                <Plus size={15} />
                创建业务组
              </Button>
            </div>
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              已配置的业务组（{groups.length}）
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3.5">
              {groups.map((g) => (
                <div
                  key={g.id}
                  className="rounded-xl p-5 flex items-start justify-between gap-4"
                  style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
                >
                  <div className="flex items-start gap-3 min-w-0">
                    <div
                      className="w-9 h-9 rounded-lg flex items-center justify-center flex-shrink-0 mt-0.5"
                      style={{ background: 'var(--accent-subtle)', color: 'var(--accent-primary)' }}
                    >
                      <Layers size={16} />
                    </div>
                    <div className="min-w-0">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-[15px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                          {g.name}
                        </span>
                        <span
                          className="px-2 py-0.5 rounded-md text-[11px] font-mono"
                          style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                        >
                          {g.code}
                        </span>
                        {g.id === 'default' && <Badge variant="subtle">默认组</Badge>}
                      </div>
                      <p className="text-xs mt-1 leading-relaxed" style={{ color: 'var(--text-muted)' }}>
                        {g.description || '独立数据隔离空间'}
                      </p>
                      <div className="text-[11px] font-mono mt-1.5" style={{ color: 'var(--text-muted)' }}>
                        ID: {g.id}
                      </div>
                    </div>
                  </div>

                  {g.id !== 'default' && (
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteGroup(g)} title="删除组">
                      <Trash2 size={14} style={{ color: 'var(--danger)' }} />
                    </Button>
                  )}
                </div>
              ))}
            </div>
          </div>
        </div>
      )}

      {/* ==================== Tab 2: Roles (Menu Permissions) ==================== */}
      {tab === 'roles' && (
        <div className="space-y-6">
          <div
            className="rounded-xl p-5 space-y-5"
            style={{ background: 'var(--bg-sidebar)', border: '1px solid var(--border-subtle)' }}
          >
            <div>
              <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
                新建角色
              </h2>
              <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                为同组内不同岗位（如产品、研发、运维）定义可访问的菜单范围；支持全局通用或限定到指定业务组
              </p>
            </div>

            <div className="grid grid-cols-1 md:grid-cols-4 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  适用范围
                </label>
                <select
                  value={newRoleGroupID}
                  onChange={(e) => setNewRoleGroupID(e.target.value)}
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none cursor-pointer"
                  style={inputStyle}
                >
                  <option value="">全局通用角色（所有组可用）</option>
                  {groups.map((g) => (
                    <option key={g.id} value={g.id}>
                      仅限组：{g.name}
                    </option>
                  ))}
                </select>
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  角色编码 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newRoleCode}
                  onChange={(e) => setNewRoleCode(e.target.value)}
                  placeholder="例如 qa"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  角色名称 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newRoleName}
                  onChange={(e) => setNewRoleName(e.target.value)}
                  placeholder="例如 测试工程师"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  备注描述
                </label>
                <input
                  value={newRoleDesc}
                  onChange={(e) => setNewRoleDesc(e.target.value)}
                  placeholder="可选"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-4 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-xs font-medium mr-1" style={{ color: 'var(--text-muted)' }}>
                  允许访问的菜单：
                </span>
                {MENU_OPTIONS.map((m) => {
                  const checked = newRoleMenus.includes(m.key);
                  return (
                    <button
                      key={m.key}
                      type="button"
                      onClick={() => setNewRoleMenus((prev) => toggleMenuInList(prev, m.key))}
                      className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-lg text-xs font-medium cursor-pointer transition-colors"
                      style={{
                        background: checked ? 'var(--accent-subtle)' : 'var(--bg-primary)',
                        color: checked ? 'var(--accent-primary)' : 'var(--text-secondary)',
                        border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                      }}
                    >
                      {checked && <Check size={12} strokeWidth={2.5} />}
                      {m.label}
                    </button>
                  );
                })}
              </div>

              <Button size="md" onClick={handleCreateRole}>
                <Plus size={15} />
                创建角色
              </Button>
            </div>
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              角色列表（{roles.length}）
            </div>
            {roles.map((r) => (
              <div
                key={r.id}
                className="rounded-xl p-5 space-y-4"
                style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
              >
                <div className="flex items-start justify-between gap-4">
                  <div className="flex items-start gap-3">
                    <div
                      className="w-9 h-9 rounded-lg flex items-center justify-center flex-shrink-0 mt-0.5"
                      style={{ background: 'var(--accent-subtle)', color: 'var(--accent-primary)' }}
                    >
                      <Shield size={16} />
                    </div>
                    <div>
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-[15px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                          {r.name}
                        </span>
                        <span
                          className="px-2 py-0.5 rounded-md text-[11px] font-mono"
                          style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                        >
                          {r.code}
                        </span>
                        <Badge variant={r.groupID ? 'warning' : 'subtle'}>
                          {r.groupID ? `仅限组：${groupNameByID(r.groupID)}` : '全局通用'}
                        </Badge>
                        {r.isBuiltin === 1 && <Badge variant="default">内置模板</Badge>}
                      </div>
                      <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
                        {r.description || '暂无描述'}
                      </p>
                    </div>
                  </div>

                  {r.isBuiltin !== 1 && (
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteRole(r)} title="删除角色">
                      <Trash2 size={14} style={{ color: 'var(--danger)' }} />
                    </Button>
                  )}
                </div>

                <div className="flex flex-wrap items-center gap-2 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
                  <span className="text-xs font-medium mr-1" style={{ color: 'var(--text-muted)' }}>
                    菜单权限：
                  </span>
                  {MENU_OPTIONS.map((m) => {
                    const checked = (r.menus || []).includes(m.key);
                    return (
                      <button
                        key={m.key}
                        type="button"
                        onClick={() => handleToggleRoleMenu(r, m.key)}
                        className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-lg text-xs font-medium cursor-pointer transition-colors"
                        style={{
                          background: checked ? 'var(--accent-subtle)' : 'var(--bg-sidebar)',
                          color: checked ? 'var(--accent-primary)' : 'var(--text-muted)',
                          border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                        }}
                      >
                        {checked && <Check size={12} strokeWidth={2.5} />}
                        {m.label}
                      </button>
                    );
                  })}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* ==================== Tab 3: Users (Group + In-Group Role Assignment) ==================== */}
      {tab === 'users' && (
        <div className="space-y-3">
          <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
            系统用户与组内角色分配（{users.length}）
          </div>
          {users.map((u) => {
            const initial = (u.displayName || u.username || 'U').slice(0, 1).toUpperCase();
            return (
              <div
                key={u.id}
                className="rounded-xl p-5 space-y-4"
                style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
              >
                <div className="flex flex-wrap items-center justify-between gap-4">
                  <div className="flex items-center gap-3">
                    <div
                      className="w-9 h-9 rounded-full flex items-center justify-center text-xs font-semibold flex-shrink-0"
                      style={{
                        background: u.isSuperAdmin === 1 ? 'var(--accent-subtle)' : 'var(--bg-tertiary)',
                        color: u.isSuperAdmin === 1 ? 'var(--accent-primary)' : 'var(--text-secondary)',
                      }}
                    >
                      {initial}
                    </div>
                    <div>
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-[15px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                          {u.displayName || u.username}
                        </span>
                        <span className="text-xs font-mono" style={{ color: 'var(--text-muted)' }}>
                          @{u.username}
                        </span>
                        <Badge variant={u.isSuperAdmin === 1 ? 'subtle' : 'default'}>
                          {u.isSuperAdmin === 1 ? '超级管理员' : `SSO · ${u.ssoProvider || 'external'}`}
                        </Badge>
                        <Badge variant={u.status === 1 ? 'success' : 'danger'} dot>
                          {u.status === 1 ? '已启用' : '已禁用'}
                        </Badge>
                      </div>
                      <div className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                        {u.email ? `${u.email} · ` : ''}
                        {u.lastLoginAt ? `最近登录：${new Date(u.lastLoginAt).toLocaleString()}` : '尚未登录'}
                      </div>
                    </div>
                  </div>

                  {u.isSuperAdmin !== 1 && (
                    <Button variant="secondary" size="sm" onClick={() => handleToggleUserStatus(u)}>
                      {u.status === 1 ? '禁用账号' : '启用账号'}
                    </Button>
                  )}
                </div>

                {u.isSuperAdmin !== 1 && (
                  <div className="space-y-2.5 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
                    <div className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
                      业务组与组内角色（勾选加入组，并选择该用户在组内的岗位角色）：
                    </div>
                    <div className="flex flex-wrap items-center gap-2.5">
                      {groups.map((g) => {
                        const membership = (u.groups || []).find((ug) => ug.groupID === g.id);
                        const checked = Boolean(membership);
                        const roleOptions = availableRolesForGroup(g.id);
                        return (
                          <div
                            key={g.id}
                            className="inline-flex items-center rounded-lg overflow-hidden"
                            style={{
                              background: checked ? 'var(--accent-subtle)' : 'var(--bg-sidebar)',
                              border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                            }}
                          >
                            <button
                              type="button"
                              onClick={() => handleToggleUserGroup(u, g.id)}
                              className="inline-flex items-center gap-1.5 h-8 px-2.5 text-xs font-medium cursor-pointer"
                              style={{
                                color: checked ? 'var(--accent-primary)' : 'var(--text-muted)',
                              }}
                            >
                              {checked && <Check size={12} strokeWidth={2.5} />}
                              <span>{g.name}</span>
                            </button>

                            {checked && membership && (
                              <select
                                value={membership.roleID}
                                onChange={(e) => handleChangeUserGroupRole(u, g.id, e.target.value)}
                                className="h-8 pl-2 pr-2 text-xs font-medium outline-none cursor-pointer"
                                style={{
                                  background: 'var(--bg-primary)',
                                  color: 'var(--text-primary)',
                                  borderLeft: '1px solid var(--accent-border)',
                                }}
                                title={`选择 ${u.username} 在「${g.name}」内的角色`}
                              >
                                {!roleOptions.some((r) => r.id === membership.roleID) && (
                                  <option value={membership.roleID} disabled>
                                    {membership.roleName || membership.roleID}（已禁用）
                                  </option>
                                )}
                                {roleOptions.map((r) => (
                                  <option key={r.id} value={r.id}>
                                    {r.name}
                                  </option>
                                ))}
                              </select>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}

      {/* ==================== Tab 4: Access Keys ==================== */}
      {tab === 'access-keys' && (
        <div className="space-y-6">
          <div
            className="rounded-xl p-5 space-y-5"
            style={{ background: 'var(--bg-sidebar)', border: '1px solid var(--border-subtle)' }}
          >
            <div>
              <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
                签发 Client SDK AK/SK
              </h2>
              <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                为远程 Worker 或业务调用方签发绑定到指定组的密钥，并独立控制最小权限范围
              </p>
            </div>

            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  凭证名称 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newAKName}
                  onChange={(e) => setNewAKName(e.target.value)}
                  placeholder="例如 billing-worker-prod"
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  绑定业务组 <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <select
                  value={newAKGroupID}
                  onChange={(e) => setNewAKGroupID(e.target.value)}
                  className="w-full h-9 px-3 rounded-lg text-[13px] outline-none cursor-pointer"
                  style={inputStyle}
                >
                  {groups.map((g) => (
                    <option key={g.id} value={g.id}>
                      {g.name} ({g.code})
                    </option>
                  ))}
                </select>
              </div>
            </div>

            <div className="space-y-2.5">
              <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                权限模式
              </label>
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                {[
                  {
                    mode: 'worker_minimal' as ScopePresetMode,
                    icon: Cpu,
                    title: 'Worker 最小权限',
                    desc: '仅允许节点注册、心跳与任务执行，禁止读写 Flow 或查看监控',
                  },
                  {
                    mode: 'full' as ScopePresetMode,
                    icon: ShieldCheck,
                    title: '全量权限',
                    desc: '拥有该业务组下全部 API 与 Worker 节点操作权限 (*)',
                  },
                  {
                    mode: 'custom' as ScopePresetMode,
                    icon: SlidersHorizontal,
                    title: '自定义权限',
                    desc: '按需精确勾选单项接口 Scope 权限',
                  },
                ].map(({ mode, icon: Icon, title, desc }) => {
                  const selected = scopeMode === mode;
                  return (
                    <button
                      key={mode}
                      type="button"
                      onClick={() => setScopeMode(mode)}
                      className="text-left rounded-xl p-3.5 cursor-pointer transition-all"
                      style={{
                        background: 'var(--bg-primary)',
                        border: `1.5px solid ${selected ? 'var(--accent-primary)' : 'var(--border-subtle)'}`,
                        boxShadow: selected ? 'var(--shadow-sm)' : 'none',
                      }}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <div
                            className="w-7 h-7 rounded-lg flex items-center justify-center flex-shrink-0"
                            style={{
                              background: selected ? 'var(--accent-subtle)' : 'var(--bg-tertiary)',
                              color: selected ? 'var(--accent-primary)' : 'var(--text-secondary)',
                            }}
                          >
                            <Icon size={14} />
                          </div>
                          <span
                            className="text-[13px] font-semibold"
                            style={{ color: selected ? 'var(--accent-primary)' : 'var(--text-primary)' }}
                          >
                            {title}
                          </span>
                        </div>
                        <div
                          className="w-4 h-4 rounded-full flex items-center justify-center flex-shrink-0"
                          style={{
                            background: selected ? 'var(--accent-primary)' : 'transparent',
                            border: `1.5px solid ${selected ? 'var(--accent-primary)' : 'var(--border-strong)'}`,
                            color: 'var(--accent-on-primary)',
                          }}
                        >
                          {selected && <Check size={10} strokeWidth={3} />}
                        </div>
                      </div>
                      <p className="text-[11px] leading-relaxed mt-2" style={{ color: 'var(--text-muted)' }}>
                        {desc}
                      </p>
                    </button>
                  );
                })}
              </div>

              {scopeMode === 'custom' && (
                <div
                  className="rounded-xl p-4 mt-2 space-y-2.5"
                  style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
                >
                  <div className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                    勾选允许的细粒度 Scope（已选 {customScopes.length} 项）
                  </div>
                  <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2">
                    {SCOPE_OPTIONS.map((sc) => {
                      const checked = customScopes.includes(sc.key);
                      return (
                        <button
                          key={sc.key}
                          type="button"
                          onClick={() => toggleCustomScope(sc.key)}
                          className="flex items-start gap-2.5 p-2.5 rounded-lg text-left cursor-pointer transition-colors"
                          style={{
                            background: checked ? 'var(--accent-subtle)' : 'var(--bg-sidebar)',
                            border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                          }}
                        >
                          <div
                            className="w-4 h-4 rounded flex items-center justify-center mt-0.5 flex-shrink-0"
                            style={{
                              background: checked ? 'var(--accent-primary)' : 'var(--bg-primary)',
                              border: `1px solid ${checked ? 'var(--accent-primary)' : 'var(--border-default)'}`,
                              color: 'var(--accent-on-primary)',
                            }}
                          >
                            {checked && <Check size={10} strokeWidth={3} />}
                          </div>
                          <div className="min-w-0">
                            <div
                              className="text-xs font-medium"
                              style={{ color: checked ? 'var(--accent-primary)' : 'var(--text-primary)' }}
                            >
                              {sc.label}
                            </div>
                            <div className="text-[11px] mt-0.5" style={{ color: 'var(--text-muted)' }}>
                              {sc.desc}
                            </div>
                            <div className="text-[10px] font-mono mt-0.5 opacity-75" style={{ color: 'var(--text-secondary)' }}>
                              {sc.key}
                            </div>
                          </div>
                        </button>
                      );
                    })}
                  </div>
                </div>
              )}
            </div>

            <div className="flex flex-wrap items-center justify-between gap-3 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
              <div className="flex flex-wrap items-center gap-1.5 text-xs" style={{ color: 'var(--text-muted)' }}>
                <span>生效范围：</span>
                {resolvedScopes.length === 0 ? (
                  <span style={{ color: 'var(--danger)' }}>未选择任何权限</span>
                ) : (
                  resolvedScopes.map((sc) => (
                    <span
                      key={sc}
                      className="px-2 py-0.5 rounded-md text-[11px] font-mono"
                      style={{ background: 'var(--bg-primary)', color: 'var(--text-secondary)', border: '1px solid var(--border-subtle)' }}
                    >
                      {SCOPE_LABEL_MAP[sc] || sc}
                    </span>
                  ))
                )}
              </div>
              <Button size="md" onClick={handleCreateAccessKey} loading={submitting}>
                <Plus size={15} />
                生成 AK/SK
              </Button>
            </div>

            {createdAK && (
              <div
                className="rounded-xl p-4 space-y-2.5"
                style={{
                  background: 'var(--success-subtle)',
                  border: '1px solid var(--success)',
                }}
              >
                <div className="flex items-center justify-between">
                  <span className="text-xs font-semibold" style={{ color: 'var(--success)' }}>
                    凭证已生成 — SecretKey 仅展示这一次，请立即妥善保存
                  </span>
                  <button
                    type="button"
                    onClick={() => setCreatedAK(null)}
                    className="p-1 rounded-md cursor-pointer"
                    style={{ color: 'var(--text-muted)' }}
                    title="关闭提示"
                  >
                    <X size={14} />
                  </button>
                </div>
                <div className="space-y-1.5 font-mono text-xs" style={{ color: 'var(--text-primary)' }}>
                  <div className="flex items-center justify-between gap-2 px-3 py-1.5 rounded-lg" style={{ background: 'var(--bg-primary)' }}>
                    <span className="truncate">AK: {createdAK.accessKey}</span>
                    <Button variant="ghost" size="sm" onClick={() => copyText(createdAK.accessKey, 'AK')}>
                      <Copy size={12} /> 复制
                    </Button>
                  </div>
                  <div className="flex items-center justify-between gap-2 px-3 py-1.5 rounded-lg" style={{ background: 'var(--bg-primary)' }}>
                    <span className="truncate">SK: {createdAK.secretKey}</span>
                    <Button variant="ghost" size="sm" onClick={() => copyText(createdAK.secretKey, 'SK')}>
                      <Copy size={12} /> 复制
                    </Button>
                  </div>
                </div>
              </div>
            )}
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              已签发的凭证（{accessKeys.length}）
            </div>
            {accessKeys.length === 0 ? (
              <div
                className="rounded-xl py-12 text-center text-xs"
                style={{ background: 'var(--bg-primary)', border: '1px dashed var(--border-default)', color: 'var(--text-muted)' }}
              >
                暂无 AK/SK 凭证，请在上方签发
              </div>
            ) : (
              accessKeys.map((ak) => (
                <div
                  key={ak.id}
                  className="rounded-xl p-5 flex flex-wrap items-start justify-between gap-4"
                  style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
                >
                  <div className="flex items-start gap-3 min-w-0">
                    <div
                      className="w-9 h-9 rounded-lg flex items-center justify-center flex-shrink-0 mt-0.5"
                      style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                    >
                      <KeyRound size={16} />
                    </div>
                    <div className="space-y-1.5 min-w-0">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-[15px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                          {ak.name}
                        </span>
                        <Badge variant="subtle">组：{groupNameByID(ak.groupID)}</Badge>
                        <Badge variant={ak.status === 1 ? 'success' : 'danger'} dot>
                          {ak.status === 1 ? '启用中' : '已禁用'}
                        </Badge>
                      </div>

                      <div className="flex items-center gap-2 text-xs font-mono" style={{ color: 'var(--text-muted)' }}>
                        <span>{ak.accessKey}</span>
                        <button
                          type="button"
                          onClick={() => copyText(ak.accessKey, 'AK')}
                          className="cursor-pointer hover:opacity-80"
                          title="复制 AccessKey"
                        >
                          <Copy size={12} />
                        </button>
                        {ak.lastUsedAt && (
                          <span className="font-sans">
                            · 最近使用：{new Date(ak.lastUsedAt).toLocaleString()}
                          </span>
                        )}
                      </div>

                      <div className="flex flex-wrap gap-1.5 pt-0.5">
                        {(ak.scopes || []).map((sc) => (
                          <span
                            key={sc}
                            className="px-2 py-0.5 rounded-md text-[11px] font-mono"
                            style={{
                              background: 'var(--bg-sidebar)',
                              color: 'var(--text-secondary)',
                              border: '1px solid var(--border-subtle)',
                            }}
                          >
                            {SCOPE_LABEL_MAP[sc] || sc}
                          </span>
                        ))}
                      </div>
                    </div>
                  </div>

                  <div className="flex items-center gap-2 flex-shrink-0">
                    <Button variant="secondary" size="sm" onClick={() => handleToggleAKStatus(ak)}>
                      {ak.status === 1 ? '禁用' : '启用'}
                    </Button>
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteAK(ak)} title="删除凭证">
                      <Trash2 size={14} style={{ color: 'var(--danger)' }} />
                    </Button>
                  </div>
                </div>
              ))
            )}
          </div>
        </div>
      )}
    </div>
  );
}
