import { useEffect, useRef, useState } from 'react';
import { Link, Outlet, useLocation, useNavigate } from 'react-router-dom';
import {
  Activity,
  Check,
  ChevronsUpDown,
  Globe,
  KeyRound,
  Layers,
  LayoutList,
  LogOut,
  Moon,
  Play,
  Plug,
  Server,
  Shield,
  Sun,
  Workflow,
} from 'lucide-react';
import { useTheme } from '../themeContext';
import { useAuthStore } from '../../store/authStore';
import { useToastStore } from '../../store/toastStore';

const NAV_GROUPS = [
  {
    title: '编排',
    items: [
      { path: '/flows', menuKey: 'flows', label: 'Flows', icon: LayoutList },
      { path: '/executions', menuKey: 'executions', label: '执行记录', icon: Play },
      { path: '/env-vars', menuKey: 'env_vars', label: '加密变量', icon: KeyRound },
    ],
  },
  {
    title: '观测与节点',
    items: [
      { path: '/monitor', menuKey: 'monitor', label: '监控中心', icon: Activity },
      { path: '/nodes', menuKey: 'nodes', label: '节点管理', icon: Server },
      { path: '/protocols', menuKey: 'protocols', label: '协议注册', icon: Plug },
    ],
  },
];

export default function Layout() {
  const location = useLocation();
  const navigate = useNavigate();
  const { theme, toggleTheme } = useTheme();
  const { config, user, principal, groups, activeGroupID, setActiveGroup, logout } = useAuthStore();
  const addToast = useToastStore((s) => s.addToast);

  const [groupMenuOpen, setGroupMenuOpen] = useState(false);
  const groupDropdownRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!groupMenuOpen) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (groupDropdownRef.current && !groupDropdownRef.current.contains(e.target as Node)) {
        setGroupMenuOpen(false);
      }
    };
    document.addEventListener('mousedown', handleClickOutside);
    return () => document.removeEventListener('mousedown', handleClickOutside);
  }, [groupMenuOpen]);

  const isActive = (path: string) => location.pathname.startsWith(path);

  const canAccessMenu = (menuKey: string) => {
    if (!config.authEnabled) return true;
    if (!principal) return false;
    if (principal.isSuperAdmin) return true;
    return (principal.menus || []).includes(menuKey) || (principal.menus || []).includes('*');
  };

  const visibleGroups = NAV_GROUPS.map((group) => ({
    ...group,
    items: group.items.filter((item) => canAccessMenu(item.menuKey)),
  })).filter((group) => group.items.length > 0);

  const activeGroupObj = groups.find((g) => g.id === activeGroupID);
  const activeGroupLabel = activeGroupID
    ? activeGroupObj?.name || activeGroupID
    : '全部业务组';

  const handleGroupChange = async (groupID: string) => {
    setGroupMenuOpen(false);
    if (groupID === activeGroupID) return;
    try {
      await setActiveGroup(groupID);
      window.location.reload();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : '切换业务组失败');
    }
  };

  const handleLogout = async () => {
    await logout();
    navigate('/login', { replace: true });
  };

  const userInitial = (user?.displayName || user?.username || 'A').slice(0, 1).toUpperCase();

  return (
    <div className="flex h-screen w-screen overflow-hidden" style={{ background: 'var(--bg-primary)' }}>
      {/* Left Navigation Sidebar */}
      <aside
        className="w-60 flex-shrink-0 flex flex-col justify-between select-none"
        style={{
          background: 'var(--bg-sidebar)',
          borderRight: '1px solid var(--border-subtle)',
        }}
      >
        <div className="flex flex-col min-h-0 flex-1">
          {/* Brand Header */}
          <div className="px-4 h-14 flex items-center justify-between flex-shrink-0">
            <div className="flex items-center gap-2.5">
              <div
                className="w-7 h-7 rounded-lg flex items-center justify-center flex-shrink-0"
                style={{
                  background: 'var(--accent-subtle)',
                  color: 'var(--accent-primary)',
                }}
              >
                <Workflow size={16} strokeWidth={2.2} />
              </div>
              <span className="text-[15px] font-semibold tracking-tight" style={{ color: 'var(--text-primary)' }}>
                DAGFlow
              </span>
            </div>

            <span
              className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full text-[11px] font-medium"
              style={{
                background: 'var(--success-subtle)',
                color: 'var(--success)',
              }}
              title="引擎在线"
            >
              <span className="w-1.5 h-1.5 rounded-full" style={{ background: 'var(--success)' }} />
              在线
            </span>
          </div>

          {/* Custom Workspace / Group Switcher */}
          {config.authEnabled && principal && (
            <div className="px-3 pb-3 relative" ref={groupDropdownRef}>
              <button
                type="button"
                onClick={() => setGroupMenuOpen((o) => !o)}
                className="w-full flex items-center justify-between gap-2 px-2.5 py-2 rounded-xl text-left cursor-pointer transition-colors"
                style={{
                  background: 'var(--bg-primary)',
                  border: `1px solid ${groupMenuOpen ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                  boxShadow: 'var(--shadow-sm)',
                }}
              >
                <div className="flex items-center gap-2 min-w-0">
                  <div
                    className="w-6 h-6 rounded-lg flex items-center justify-center flex-shrink-0"
                    style={{
                      background: activeGroupID ? 'var(--accent-subtle)' : 'var(--bg-tertiary)',
                      color: activeGroupID ? 'var(--accent-primary)' : 'var(--text-secondary)',
                    }}
                  >
                    {activeGroupID ? <Layers size={13} /> : <Globe size={13} />}
                  </div>
                  <div className="min-w-0">
                    <div className="text-xs font-medium truncate" style={{ color: 'var(--text-primary)' }}>
                      {activeGroupLabel}
                    </div>
                    <div className="text-[10px] truncate" style={{ color: 'var(--text-muted)' }}>
                      {activeGroupID ? activeGroupObj?.code || '当前工作组' : '全局视图'}
                    </div>
                  </div>
                </div>
                <ChevronsUpDown size={14} className="flex-shrink-0" style={{ color: 'var(--text-muted)' }} />
              </button>

              {groupMenuOpen && (
                <div
                  className="absolute left-3 right-3 top-full mt-1 py-1.5 rounded-xl z-50 max-h-64 overflow-y-auto"
                  style={{
                    background: 'var(--bg-elevated)',
                    border: '1px solid var(--border-default)',
                    boxShadow: 'var(--shadow-lg)',
                  }}
                >
                  <div className="px-3 py-1 text-[10px] font-medium uppercase tracking-wider" style={{ color: 'var(--text-muted)' }}>
                    切换工作组
                  </div>

                  {principal.isSuperAdmin && (
                    <button
                      type="button"
                      onClick={() => handleGroupChange('')}
                      className="w-full flex items-center justify-between px-3 py-2 text-xs cursor-pointer transition-colors"
                      style={{
                        background: !activeGroupID ? 'var(--accent-subtle)' : 'transparent',
                        color: !activeGroupID ? 'var(--accent-primary)' : 'var(--text-primary)',
                      }}
                    >
                      <span className="flex items-center gap-2 truncate">
                        <Globe size={13} />
                        <span className="truncate">全部业务组（全局）</span>
                      </span>
                      {!activeGroupID && <Check size={13} className="flex-shrink-0" />}
                    </button>
                  )}

                  {groups.map((g) => {
                    const selected = activeGroupID === g.id;
                    return (
                      <button
                        key={g.id}
                        type="button"
                        onClick={() => handleGroupChange(g.id)}
                        className="w-full flex items-center justify-between px-3 py-2 text-xs cursor-pointer transition-colors"
                        style={{
                          background: selected ? 'var(--accent-subtle)' : 'transparent',
                          color: selected ? 'var(--accent-primary)' : 'var(--text-primary)',
                        }}
                      >
                        <span className="flex items-center gap-2 min-w-0">
                          <Layers size={13} className="flex-shrink-0" />
                          <span className="truncate">{g.name}</span>
                        </span>
                        {selected && <Check size={13} className="flex-shrink-0" />}
                      </button>
                    );
                  })}
                </div>
              )}
            </div>
          )}

          {/* Navigation Links */}
          <nav className="px-3 py-1 space-y-5 overflow-y-auto flex-1">
            {visibleGroups.map((group) => (
              <div key={group.title}>
                <div
                  className="px-2.5 mb-1.5 text-[11px] font-medium tracking-wide"
                  style={{ color: 'var(--text-muted)' }}
                >
                  {group.title}
                </div>
                <div className="space-y-0.5">
                  {group.items.map(({ path, label, icon: Icon }) => {
                    const active = isActive(path);
                    return (
                      <Link
                        key={path}
                        to={path}
                        className="flex items-center gap-2.5 px-3 py-2 text-[13px] font-medium rounded-xl transition-colors duration-150"
                        style={{
                          background: active ? 'var(--accent-subtle)' : 'transparent',
                          color: active ? 'var(--accent-primary)' : 'var(--text-secondary)',
                        }}
                        onMouseEnter={(e) => {
                          if (!active) {
                            e.currentTarget.style.background = 'var(--bg-hover)';
                            e.currentTarget.style.color = 'var(--text-primary)';
                          }
                        }}
                        onMouseLeave={(e) => {
                          if (!active) {
                            e.currentTarget.style.background = 'transparent';
                            e.currentTarget.style.color = 'var(--text-secondary)';
                          }
                        }}
                      >
                        <Icon size={16} strokeWidth={active ? 2.2 : 1.8} />
                        <span>{label}</span>
                      </Link>
                    );
                  })}
                </div>
              </div>
            ))}

            {config.authEnabled && principal?.isSuperAdmin && (
              <div>
                <div
                  className="px-2.5 mb-1.5 text-[11px] font-medium tracking-wide"
                  style={{ color: 'var(--text-muted)' }}
                >
                  系统
                </div>
                <Link
                  to="/access-control"
                  className="flex items-center gap-2.5 px-3 py-2 text-[13px] font-medium rounded-xl transition-colors duration-150"
                  style={{
                    background: isActive('/access-control') ? 'var(--accent-subtle)' : 'transparent',
                    color: isActive('/access-control') ? 'var(--accent-primary)' : 'var(--text-secondary)',
                  }}
                  onMouseEnter={(e) => {
                    if (!isActive('/access-control')) {
                      e.currentTarget.style.background = 'var(--bg-hover)';
                      e.currentTarget.style.color = 'var(--text-primary)';
                    }
                  }}
                  onMouseLeave={(e) => {
                    if (!isActive('/access-control')) {
                      e.currentTarget.style.background = 'transparent';
                      e.currentTarget.style.color = 'var(--text-secondary)';
                    }
                  }}
                >
                  <Shield size={16} strokeWidth={isActive('/access-control') ? 2.2 : 1.8} />
                  <span>权限管理</span>
                </Link>
              </div>
            )}
          </nav>
        </div>

        {/* Bottom User Profile & Theme Bar */}
        <div className="p-3" style={{ borderTop: '1px solid var(--border-subtle)' }}>
          {config.authEnabled && user ? (
            <div
              className="flex items-center justify-between gap-2 px-2.5 py-2 rounded-xl"
              style={{
                background: 'var(--bg-primary)',
                border: '1px solid var(--border-subtle)',
              }}
            >
              <div className="flex items-center gap-2.5 min-w-0">
                <div
                  className="w-7 h-7 rounded-full flex items-center justify-center text-xs font-semibold flex-shrink-0"
                  style={{
                    background: 'var(--accent-subtle)',
                    color: 'var(--accent-primary)',
                  }}
                >
                  {userInitial}
                </div>
                <div className="min-w-0">
                  <div className="text-xs font-medium truncate" style={{ color: 'var(--text-primary)' }} title={user.username}>
                    {user.displayName || user.username}
                  </div>
                  <div className="text-[10px] truncate" style={{ color: 'var(--text-muted)' }}>
                    {user.isSuperAdmin === 1 ? '超级管理员' : `@${user.username}`}
                  </div>
                </div>
              </div>

              <div className="flex items-center gap-0.5 flex-shrink-0">
                <button
                  type="button"
                  onClick={toggleTheme}
                  className="p-1.5 rounded-lg cursor-pointer transition-colors"
                  style={{ color: 'var(--text-muted)' }}
                  onMouseEnter={(e) => {
                    e.currentTarget.style.background = 'var(--bg-hover)';
                    e.currentTarget.style.color = 'var(--text-primary)';
                  }}
                  onMouseLeave={(e) => {
                    e.currentTarget.style.background = 'transparent';
                    e.currentTarget.style.color = 'var(--text-muted)';
                  }}
                  title={theme === 'light' ? '切换深色模式' : '切换浅色模式'}
                >
                  {theme === 'light' ? <Moon size={14} /> : <Sun size={14} />}
                </button>
                <button
                  type="button"
                  onClick={handleLogout}
                  className="p-1.5 rounded-lg cursor-pointer transition-colors"
                  style={{ color: 'var(--text-muted)' }}
                  onMouseEnter={(e) => {
                    e.currentTarget.style.background = 'var(--danger-subtle)';
                    e.currentTarget.style.color = 'var(--danger)';
                  }}
                  onMouseLeave={(e) => {
                    e.currentTarget.style.background = 'transparent';
                    e.currentTarget.style.color = 'var(--text-muted)';
                  }}
                  title="退出登录"
                >
                  <LogOut size={14} />
                </button>
              </div>
            </div>
          ) : (
            <button
              onClick={toggleTheme}
              className="w-full flex items-center justify-between px-3 py-2 rounded-xl text-xs font-medium transition-colors cursor-pointer"
              style={{
                background: 'transparent',
                color: 'var(--text-secondary)',
              }}
              onMouseEnter={(e) => {
                e.currentTarget.style.background = 'var(--bg-hover)';
                e.currentTarget.style.color = 'var(--text-primary)';
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.background = 'transparent';
                e.currentTarget.style.color = 'var(--text-secondary)';
              }}
              title={theme === 'light' ? '切换深色模式' : '切换浅色模式'}
            >
              <span className="flex items-center gap-2">
                {theme === 'light' ? <Moon size={15} /> : <Sun size={15} />}
                {theme === 'light' ? '深色主题' : '浅色主题'}
              </span>
            </button>
          )}
        </div>
      </aside>

      {/* Main Content */}
      <main className="flex-1 h-full min-w-0 overflow-auto">
        <Outlet />
      </main>
    </div>
  );
}
