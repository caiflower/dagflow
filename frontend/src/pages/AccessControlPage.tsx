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
import { translate, useI18n, useI18nStore, type TranslationKey } from '../i18n';
import Button from '../components/ui/Button';
import Badge from '../components/ui/Badge';

const MENU_OPTIONS: { key: string; labelKey: TranslationKey }[] = [
  { key: 'flows', labelKey: 'nav.flows' },
  { key: 'executions', labelKey: 'nav.executions' },
  { key: 'monitor', labelKey: 'nav.monitor' },
  { key: 'nodes', labelKey: 'nav.nodes' },
  { key: 'protocols', labelKey: 'nav.protocols' },
  { key: 'env_vars', labelKey: 'nav.envVars' },
];

const WORKER_MINIMAL_SCOPES = ['worker:register', 'execution:run', 'execution:read'];

const SCOPE_OPTIONS: { key: string; labelKey: TranslationKey; descKey: TranslationKey }[] = [
  { key: 'worker:register', labelKey: 'ac.scope.workerRegister', descKey: 'ac.scope.workerRegisterDesc' },
  { key: 'execution:run', labelKey: 'ac.scope.execRun', descKey: 'ac.scope.execRunDesc' },
  { key: 'execution:read', labelKey: 'ac.scope.execRead', descKey: 'ac.scope.execReadDesc' },
  { key: 'flow:read', labelKey: 'ac.scope.flowRead', descKey: 'ac.scope.flowReadDesc' },
  { key: 'flow:write', labelKey: 'ac.scope.flowWrite', descKey: 'ac.scope.flowWriteDesc' },
  { key: 'protocol:read', labelKey: 'ac.scope.protocolRead', descKey: 'ac.scope.protocolReadDesc' },
  { key: 'monitor:read', labelKey: 'ac.scope.monitorRead', descKey: 'ac.scope.monitorReadDesc' },
  { key: 'env:read', labelKey: 'ac.scope.envRead', descKey: 'ac.scope.envReadDesc' },
  { key: 'env:write', labelKey: 'ac.scope.envWrite', descKey: 'ac.scope.envWriteDesc' },
];

type TabKey = 'groups' | 'roles' | 'users' | 'access-keys';
type ScopePresetMode = 'worker_minimal' | 'full' | 'custom';

export default function AccessControlPage() {
  const { locale, t } = useI18n();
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
      addToast('error', err instanceof Error ? err.message : translate(useI18nStore.getState().locale, 'ac.toast.loadFailed'));
    } finally {
      setLoading(false);
    }
  }, [addToast]);

  useEffect(() => {
    let active = true;
    Promise.all([
      authApi.listGroups(),
      authApi.listRoles(),
      authApi.listUsers(),
      authApi.listAccessKeys(),
    ])
      .then(([gList, rList, uList, akList]) => {
        if (!active) return;
        setGroups(gList);
        setRoles(rList);
        setUsers(uList);
        setAccessKeys(akList);
        setNewAKGroupID((prev) => (gList.length > 0 && !gList.some((g) => g.id === prev) ? gList[0].id : prev));
        setNewRoleGroupID((prev) => (prev && !gList.some((g) => g.id === prev) ? '' : prev));
      })
      .catch((err) => {
        if (!active) return;
        addToast('error', err instanceof Error ? err.message : translate(useI18nStore.getState().locale, 'ac.toast.loadFailed'));
      });
    return () => {
      active = false;
    };
  }, [addToast]);

  const toggleMenuInList = (list: string[], key: string) =>
    list.includes(key) ? list.filter((k) => k !== key) : [...list, key];

  const availableRolesForGroup = (groupID: string) =>
    roles.filter((r) => r.status === 1 && (r.groupID === '' || r.groupID === groupID));

  const defaultRoleIDForGroup = (groupID: string) => {
    const candidates = availableRolesForGroup(groupID);
    const rd = candidates.find((r) => r.id === 'role_rd');
    return rd?.id || candidates[0]?.id || 'role_rd';
  };

  const formatScopeTag = (sc: string) => (sc === '*' ? t('ac.scope.allTag') : sc);

  // --- Group Handlers ---
  const handleCreateGroup = async () => {
    if (submitting) return;
    if (!newGroupCode.trim() || !newGroupName.trim()) {
      addToast('error', t('ac.toast.groupRequired'));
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
      addToast('success', t('ac.toast.groupCreated'));
      await Promise.all([loadAll(), useAuthStore.getState().refreshMe()]);
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.groupCreateFailed'));
    } finally {
      setSubmitting(false);
    }
  };

  const handleDeleteGroup = async (g: GroupItem) => {
    if (submitting) return;
    if (!window.confirm(t('ac.confirm.deleteGroup', { name: g.name }))) {
      return;
    }
    setSubmitting(true);
    try {
      await authApi.deleteGroup(g.id);
      addToast('success', t('ac.toast.groupDeleted', { name: g.name }));
      await Promise.all([loadAll(), useAuthStore.getState().refreshMe()]);
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.groupDeleteFailed'));
    } finally {
      setSubmitting(false);
    }
  };

  // --- Role Handlers ---
  const handleCreateRole = async () => {
    if (!newRoleCode.trim() || !newRoleName.trim()) {
      addToast('error', t('ac.toast.roleRequired'));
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
      addToast('success', t('ac.toast.roleCreated'));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.roleCreateFailed'));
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
      addToast('success', t('ac.toast.roleUpdated', { name: r.name }));
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.roleUpdateFailed'));
    }
  };

  const handleDeleteRole = async (r: RoleItem) => {
    if (!window.confirm(t('ac.confirm.deleteRole', { name: r.name }))) {
      return;
    }
    try {
      await authApi.deleteRole(r.id);
      addToast('success', t('ac.toast.roleDeleted', { name: r.name }));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.roleDeleteFailed'));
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
      addToast('success', t('ac.toast.userGroupsUpdated', { username: u.username }));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.userGroupsFailed'));
    }
  };

  const handleChangeUserGroupRole = async (u: UserItem, groupID: string, roleID: string) => {
    const nextGroups = (u.groups || []).map((g) =>
      g.groupID === groupID ? { groupID: g.groupID, roleID } : { groupID: g.groupID, roleID: g.roleID },
    );
    try {
      await authApi.setUserGroups(u.id, nextGroups);
      addToast('success', t('ac.toast.userRoleUpdated', { username: u.username }));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.userRoleFailed'));
    }
  };

  const handleToggleUserStatus = async (u: UserItem) => {
    const nextStatus = u.status === 1 ? 0 : 1;
    try {
      await authApi.updateUserStatus(u.id, nextStatus);
      addToast('success', nextStatus === 1 ? t('ac.toast.userEnabled') : t('ac.toast.userDisabled'));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.userStatusFailed'));
    }
  };

  // --- Access Key Handlers ---
  const handleCreateAccessKey = async () => {
    if (submitting) return;
    if (!newAKName.trim() || !newAKGroupID) {
      addToast('error', t('ac.toast.akRequired'));
      return;
    }
    if (resolvedScopes.length === 0) {
      addToast('error', t('ac.toast.akScopeRequired'));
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
      addToast('success', t('ac.toast.akCreated'));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.akCreateFailed'));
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
      addToast('success', nextStatus === 1 ? t('ac.toast.akEnabled') : t('ac.toast.akDisabled'));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.akStatusFailed'));
    }
  };

  const handleDeleteAK = async (ak: AccessKeyItem) => {
    if (!window.confirm(t('ac.confirm.deleteAk', { name: ak.name, ak: ak.accessKey }))) {
      return;
    }
    try {
      await authApi.deleteAccessKey(ak.id);
      addToast('success', t('ac.toast.akDeleted'));
      await loadAll();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('ac.toast.akDeleteFailed'));
    }
  };

  const copyText = (text: string, label: string) => {
    navigator.clipboard
      .writeText(text)
      .then(() => addToast('success', t('ac.toast.copied', { label })))
      .catch(() => addToast('error', t('ac.toast.copyFailed', { label })));
  };

  const groupNameByID = (id: string) => groups.find((g) => g.id === id)?.name || id;
  const dateLocale = locale === 'zh' ? 'zh-CN' : 'en-US';

  const inputStyle = {
    background: 'var(--bg-input)',
    color: 'var(--text-primary)',
    border: '1px solid var(--border-default)',
  };

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7 space-y-6">
      <PageHeader title={t('accessControl.title')} />

      {/* Tier 2: Underline Tabs */}
      <div
        className="flex flex-wrap items-center gap-7"
        style={{ borderBottom: '1px solid var(--border-subtle)' }}
      >
        {[
          { key: 'groups' as TabKey, label: t('ac.tab.groups'), count: groups.length, icon: Layers },
          { key: 'roles' as TabKey, label: t('ac.tab.roles'), count: roles.length, icon: UserCog },
          { key: 'users' as TabKey, label: t('ac.tab.users'), count: users.length, icon: Users },
          { key: 'access-keys' as TabKey, label: t('ac.tab.accessKeys'), count: accessKeys.length, icon: KeyRound },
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
                className="px-1.5 py-0.5 rounded-md text-[11px] font-mono leading-none tabular-nums"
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
          {t('common.loading')}
        </div>
      )}

      {/* ==================== Tab 1: Groups ==================== */}
      {tab === 'groups' && (
        <div className="space-y-6">
          <div className="surface-card p-5 space-y-4">
            <div>
              <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
                {t('ac.groups.newTitle')}
              </h2>
              <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
                {t('ac.groups.isolationHint')}
              </p>
            </div>

            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.groups.codeLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newGroupCode}
                  onChange={(e) => setNewGroupCode(e.target.value)}
                  placeholder={t('ac.groups.codePlaceholder')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.groups.nameLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newGroupName}
                  onChange={(e) => setNewGroupName(e.target.value)}
                  placeholder={t('ac.groups.namePlaceholder')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.common.descLabel')}
                </label>
                <input
                  value={newGroupDesc}
                  onChange={(e) => setNewGroupDesc(e.target.value)}
                  placeholder={t('ac.common.optional')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
            </div>

            <div className="flex justify-end pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
              <Button size="md" onClick={handleCreateGroup} loading={submitting}>
                <Plus size={15} />
                {t('ac.groups.createBtn')}
              </Button>
            </div>
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              {t('ac.groups.listTitle', { count: groups.length })}
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3.5">
              {groups.map((g) => (
                <div
                  key={g.id}
                  className="surface-card p-5 flex items-start justify-between gap-4"
                >
                  <div className="flex items-start gap-3 min-w-0">
                    <div
                      className="w-9 h-9 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0 mt-0.5"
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
                          className="px-2 py-0.5 rounded-[var(--radius-sm)] text-[11px] font-mono"
                          style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                        >
                          {g.code}
                        </span>
                        {g.id === 'default' && <Badge variant="subtle">{t('ac.groups.defaultBadge')}</Badge>}
                      </div>
                      {g.description && (
                        <p className="text-xs mt-1 leading-relaxed" style={{ color: 'var(--text-muted)' }}>
                          {g.description}
                        </p>
                      )}
                      <div className="text-[11px] font-mono mt-1.5" style={{ color: 'var(--text-muted)' }}>
                        ID: {g.id}
                      </div>
                    </div>
                  </div>

                  {g.id !== 'default' && (
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteGroup(g)} title={t('common.delete')}>
                      <Trash2 size={14} style={{ color: 'var(--danger)' }} />
                    </Button>
                  )}
                </div>
              ))}
            </div>
          </div>
        </div>
      )}

      {/* ==================== Tab 2: Roles ==================== */}
      {tab === 'roles' && (
        <div className="space-y-6">
          <div className="surface-card p-5 space-y-5">
            <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
              {t('ac.roles.newTitle')}
            </h2>

            <div className="grid grid-cols-1 md:grid-cols-4 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.roles.scopeLabel')}
                </label>
                <select
                  value={newRoleGroupID}
                  onChange={(e) => setNewRoleGroupID(e.target.value)}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none cursor-pointer"
                  style={inputStyle}
                >
                  <option value="">{t('ac.roles.globalOption')}</option>
                  {groups.map((g) => (
                    <option key={g.id} value={g.id}>
                      {t('ac.roles.groupOnlyOption', { name: g.name })}
                    </option>
                  ))}
                </select>
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.roles.codeLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newRoleCode}
                  onChange={(e) => setNewRoleCode(e.target.value)}
                  placeholder={t('ac.roles.codePlaceholder')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.roles.nameLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newRoleName}
                  onChange={(e) => setNewRoleName(e.target.value)}
                  placeholder={t('ac.roles.namePlaceholder')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.common.descLabel')}
                </label>
                <input
                  value={newRoleDesc}
                  onChange={(e) => setNewRoleDesc(e.target.value)}
                  placeholder={t('ac.common.optional')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-4 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-xs font-medium mr-1" style={{ color: 'var(--text-muted)' }}>
                  {t('ac.roles.menusLabel')}
                </span>
                {MENU_OPTIONS.map((m) => {
                  const checked = newRoleMenus.includes(m.key);
                  return (
                    <button
                      key={m.key}
                      type="button"
                      onClick={() => setNewRoleMenus((prev) => toggleMenuInList(prev, m.key))}
                      className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-[var(--radius-md)] text-xs font-medium cursor-pointer transition-colors"
                      style={{
                        background: checked ? 'var(--accent-subtle)' : 'var(--bg-primary)',
                        color: checked ? 'var(--accent-primary)' : 'var(--text-secondary)',
                        border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                      }}
                    >
                      {checked && <Check size={12} strokeWidth={2.5} />}
                      {t(m.labelKey)}
                    </button>
                  );
                })}
              </div>

              <Button size="md" onClick={handleCreateRole}>
                <Plus size={15} />
                {t('ac.roles.createBtn')}
              </Button>
            </div>
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              {t('ac.roles.listTitle', { count: roles.length })}
            </div>
            {roles.map((r) => (
              <div key={r.id} className="surface-card p-5 space-y-4">
                <div className="flex items-start justify-between gap-4">
                  <div className="flex items-start gap-3">
                    <div
                      className="w-9 h-9 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0 mt-0.5"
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
                          className="px-2 py-0.5 rounded-[var(--radius-sm)] text-[11px] font-mono"
                          style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                        >
                          {r.code}
                        </span>
                        <Badge variant={r.groupID ? 'warning' : 'subtle'}>
                          {r.groupID ? t('ac.roles.groupOnlyOption', { name: groupNameByID(r.groupID) }) : t('ac.roles.globalBadge')}
                        </Badge>
                        {r.isBuiltin === 1 && <Badge variant="default">{t('ac.roles.builtinBadge')}</Badge>}
                      </div>
                      {r.description && (
                        <p className="text-xs mt-1" style={{ color: 'var(--text-muted)' }}>
                          {r.description}
                        </p>
                      )}
                    </div>
                  </div>

                  {r.isBuiltin !== 1 && (
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteRole(r)} title={t('common.delete')}>
                      <Trash2 size={14} style={{ color: 'var(--danger)' }} />
                    </Button>
                  )}
                </div>

                <div className="flex flex-wrap items-center gap-2 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
                  <span className="text-xs font-medium mr-1" style={{ color: 'var(--text-muted)' }}>
                    {t('ac.roles.menuPermsLabel')}
                  </span>
                  {MENU_OPTIONS.map((m) => {
                    const checked = (r.menus || []).includes(m.key);
                    return (
                      <button
                        key={m.key}
                        type="button"
                        onClick={() => handleToggleRoleMenu(r, m.key)}
                        className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-[var(--radius-md)] text-xs font-medium cursor-pointer transition-colors"
                        style={{
                          background: checked ? 'var(--accent-subtle)' : 'var(--bg-primary)',
                          color: checked ? 'var(--accent-primary)' : 'var(--text-muted)',
                          border: `1px solid ${checked ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                        }}
                      >
                        {checked && <Check size={12} strokeWidth={2.5} />}
                        {t(m.labelKey)}
                      </button>
                    );
                  })}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* ==================== Tab 3: Users ==================== */}
      {tab === 'users' && (
        <div className="space-y-3">
          <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
            {t('ac.users.listTitle', { count: users.length })}
          </div>
          {users.map((u) => {
            const initial = (u.displayName || u.username || 'U').slice(0, 1).toUpperCase();
            return (
              <div key={u.id} className="surface-card p-5 space-y-4">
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
                          {u.isSuperAdmin === 1 ? t('nav.superAdmin') : `SSO · ${u.ssoProvider || 'external'}`}
                        </Badge>
                        <Badge variant={u.status === 1 ? 'success' : 'danger'} dot>
                          {u.status === 1 ? t('ac.status.enabled') : t('ac.status.disabled')}
                        </Badge>
                      </div>
                      <div className="text-xs mt-0.5 tabular-nums" style={{ color: 'var(--text-muted)' }}>
                        {u.email ? `${u.email} · ` : ''}
                        {u.lastLoginAt
                          ? t('ac.users.lastLogin', { time: new Date(u.lastLoginAt).toLocaleString(dateLocale) })
                          : t('ac.users.neverLoggedIn')}
                      </div>
                    </div>
                  </div>

                  {u.isSuperAdmin !== 1 && (
                    <Button variant="secondary" size="sm" onClick={() => handleToggleUserStatus(u)}>
                      {u.status === 1 ? t('ac.users.disableBtn') : t('ac.users.enableBtn')}
                    </Button>
                  )}
                </div>

                {u.isSuperAdmin !== 1 && (
                  <div className="space-y-2.5 pt-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
                    <div className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
                      {t('ac.users.groupsAndRoles')}
                    </div>
                    <div className="flex flex-wrap items-center gap-2.5">
                      {groups.map((g) => {
                        const membership = (u.groups || []).find((ug) => ug.groupID === g.id);
                        const checked = Boolean(membership);
                        const roleOptions = availableRolesForGroup(g.id);
                        return (
                          <div
                            key={g.id}
                            className="inline-flex items-center rounded-[var(--radius-md)] overflow-hidden"
                            style={{
                              background: checked ? 'var(--accent-subtle)' : 'var(--bg-primary)',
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
                                  background: 'var(--bg-secondary)',
                                  color: 'var(--text-primary)',
                                  borderLeft: '1px solid var(--accent-border)',
                                }}
                              >
                                {!roleOptions.some((r) => r.id === membership.roleID) && (
                                  <option value={membership.roleID} disabled>
                                    {membership.roleName || membership.roleID} ({t('ac.status.disabled')})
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
          <div className="surface-card p-5 space-y-5">
            <h2 className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>
              {t('ac.ak.newTitle')}
            </h2>

            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.ak.nameLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <input
                  value={newAKName}
                  onChange={(e) => setNewAKName(e.target.value)}
                  placeholder={t('ac.ak.namePlaceholder')}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none"
                  style={inputStyle}
                />
              </div>
              <div className="space-y-1.5">
                <label className="block text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                  {t('ac.ak.groupLabel')} <span style={{ color: 'var(--danger)' }}>*</span>
                </label>
                <select
                  value={newAKGroupID}
                  onChange={(e) => setNewAKGroupID(e.target.value)}
                  className="w-full h-9 px-3 rounded-[var(--radius-md)] text-[13px] outline-none cursor-pointer"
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
                {t('ac.ak.scopeModeLabel')}
              </label>
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                {[
                  {
                    mode: 'worker_minimal' as ScopePresetMode,
                    icon: Cpu,
                    title: t('ac.ak.preset.workerTitle'),
                    desc: t('ac.ak.preset.workerDesc'),
                  },
                  {
                    mode: 'full' as ScopePresetMode,
                    icon: ShieldCheck,
                    title: t('ac.ak.preset.fullTitle'),
                    desc: t('ac.ak.preset.fullDesc'),
                  },
                  {
                    mode: 'custom' as ScopePresetMode,
                    icon: SlidersHorizontal,
                    title: t('ac.ak.preset.customTitle'),
                    desc: t('ac.ak.preset.customDesc'),
                  },
                ].map(({ mode, icon: Icon, title, desc }) => {
                  const selected = scopeMode === mode;
                  return (
                    <button
                      key={mode}
                      type="button"
                      onClick={() => setScopeMode(mode)}
                      className="text-left rounded-[var(--radius-lg)] p-3.5 cursor-pointer transition-all"
                      style={{
                        background: 'var(--bg-primary)',
                        border: `1.5px solid ${selected ? 'var(--accent-primary)' : 'var(--border-subtle)'}`,
                        boxShadow: selected ? 'var(--shadow-sm)' : 'none',
                      }}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <div
                            className="w-7 h-7 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0"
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
                  className="rounded-[var(--radius-lg)] p-4 mt-2 space-y-2.5"
                  style={{ background: 'var(--bg-primary)', border: '1px solid var(--border-subtle)' }}
                >
                  <div className="text-xs font-medium" style={{ color: 'var(--text-secondary)' }}>
                    {t('ac.ak.customSelected', { count: customScopes.length })}
                  </div>
                  <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2">
                    {SCOPE_OPTIONS.map((sc) => {
                      const checked = customScopes.includes(sc.key);
                      return (
                        <button
                          key={sc.key}
                          type="button"
                          onClick={() => toggleCustomScope(sc.key)}
                          className="flex items-start gap-2.5 p-2.5 rounded-[var(--radius-md)] text-left cursor-pointer transition-colors"
                          style={{
                            background: checked ? 'var(--accent-subtle)' : 'var(--bg-secondary)',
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
                              {t(sc.labelKey)}
                            </div>
                            <div className="text-[11px] mt-0.5" style={{ color: 'var(--text-muted)' }}>
                              {t(sc.descKey)}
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
                <span>{t('ac.ak.effectiveScopes')}</span>
                {resolvedScopes.length === 0 ? (
                  <span style={{ color: 'var(--danger)' }}>{t('ac.ak.noScopeSelected')}</span>
                ) : (
                  resolvedScopes.map((sc) => (
                    <span
                      key={sc}
                      className="px-2 py-0.5 rounded-[var(--radius-sm)] text-[11px] font-mono"
                      style={{ background: 'var(--bg-primary)', color: 'var(--text-secondary)', border: '1px solid var(--border-subtle)' }}
                    >
                      {formatScopeTag(sc)}
                    </span>
                  ))
                )}
              </div>
              <Button size="md" onClick={handleCreateAccessKey} loading={submitting}>
                <Plus size={15} />
                {t('ac.ak.createBtn')}
              </Button>
            </div>

            {createdAK && (
              <div
                className="rounded-[var(--radius-lg)] p-4 space-y-2.5"
                style={{
                  background: 'var(--success-subtle)',
                  border: '1px solid var(--success)',
                }}
              >
                <div className="flex items-center justify-between">
                  <span className="text-xs font-semibold" style={{ color: 'var(--success)' }}>
                    {t('ac.ak.secretOnceNotice')}
                  </span>
                  <button
                    type="button"
                    onClick={() => setCreatedAK(null)}
                    className="p-1 rounded-md cursor-pointer"
                    style={{ color: 'var(--text-muted)' }}
                    aria-label={t('common.cancel')}
                  >
                    <X size={14} />
                  </button>
                </div>
                <div className="space-y-1.5 font-mono text-xs" style={{ color: 'var(--text-primary)' }}>
                  <div className="flex items-center justify-between gap-2 px-3 py-1.5 rounded-[var(--radius-md)]" style={{ background: 'var(--bg-secondary)' }}>
                    <span className="truncate">AK: {createdAK.accessKey}</span>
                    <Button variant="ghost" size="sm" onClick={() => copyText(createdAK.accessKey, 'AK')}>
                      <Copy size={12} /> {t('ac.common.copy')}
                    </Button>
                  </div>
                  <div className="flex items-center justify-between gap-2 px-3 py-1.5 rounded-[var(--radius-md)]" style={{ background: 'var(--bg-secondary)' }}>
                    <span className="truncate">SK: {createdAK.secretKey}</span>
                    <Button variant="ghost" size="sm" onClick={() => copyText(createdAK.secretKey, 'SK')}>
                      <Copy size={12} /> {t('ac.common.copy')}
                    </Button>
                  </div>
                </div>
              </div>
            )}
          </div>

          <div className="space-y-3">
            <div className="text-xs font-medium px-1" style={{ color: 'var(--text-muted)' }}>
              {t('ac.ak.listTitle', { count: accessKeys.length })}
            </div>
            {accessKeys.length === 0 ? (
              <div
                className="surface-card py-12 text-center text-xs"
                style={{ borderStyle: 'dashed', color: 'var(--text-muted)' }}
              >
                {t('ac.ak.empty')}
              </div>
            ) : (
              accessKeys.map((ak) => (
                <div
                  key={ak.id}
                  className="surface-card p-5 flex flex-wrap items-start justify-between gap-4"
                >
                  <div className="flex items-start gap-3 min-w-0">
                    <div
                      className="w-9 h-9 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0 mt-0.5"
                      style={{ background: 'var(--bg-tertiary)', color: 'var(--text-secondary)' }}
                    >
                      <KeyRound size={16} />
                    </div>
                    <div className="space-y-1.5 min-w-0">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-[15px] font-semibold" style={{ color: 'var(--text-primary)' }}>
                          {ak.name}
                        </span>
                        <Badge variant="subtle">{groupNameByID(ak.groupID)}</Badge>
                        <Badge variant={ak.status === 1 ? 'success' : 'danger'} dot>
                          {ak.status === 1 ? t('ac.status.enabled') : t('ac.status.disabled')}
                        </Badge>
                      </div>

                      <div className="flex items-center gap-2 text-xs font-mono" style={{ color: 'var(--text-muted)' }}>
                        <span>{ak.accessKey}</span>
                        <button
                          type="button"
                          onClick={() => copyText(ak.accessKey, 'AK')}
                          className="cursor-pointer hover:opacity-80"
                          title={t('ac.common.copy')}
                        >
                          <Copy size={12} />
                        </button>
                        {ak.lastUsedAt && (
                          <span className="font-sans">
                            · {t('ac.ak.lastUsed', { time: new Date(ak.lastUsedAt).toLocaleString(dateLocale) })}
                          </span>
                        )}
                      </div>

                      <div className="flex flex-wrap gap-1.5 pt-0.5">
                        {(ak.scopes || []).map((sc) => (
                          <span
                            key={sc}
                            className="px-2 py-0.5 rounded-[var(--radius-sm)] text-[11px] font-mono"
                            style={{
                              background: 'var(--bg-primary)',
                              color: 'var(--text-secondary)',
                              border: '1px solid var(--border-subtle)',
                            }}
                          >
                            {formatScopeTag(sc)}
                          </span>
                        ))}
                      </div>
                    </div>
                  </div>

                  <div className="flex items-center gap-2 flex-shrink-0">
                    <Button variant="secondary" size="sm" onClick={() => handleToggleAKStatus(ak)}>
                      {ak.status === 1 ? t('ac.ak.disableBtn') : t('ac.ak.enableBtn')}
                    </Button>
                    <Button variant="ghost" size="sm" onClick={() => handleDeleteAK(ak)} title={t('common.delete')}>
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
