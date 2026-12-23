import { useCallback, useEffect, useRef, useState } from 'react';
import { Link, Outlet, useLocation, useNavigate } from 'react-router-dom';
import {
  Activity,
  Check,
  ChevronsUpDown,
  Globe,
  KeyRound,
  Languages,
  Layers,
  LayoutList,
  LogOut,
  Menu,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  Play,
  Plug,
  Search,
  Server,
  Shield,
  Sun,
  X,
} from 'lucide-react';
import BrandLogo from '../ui/BrandLogo';
import CommandPalette from './CommandPalette';
import { useTheme } from '../themeContext';
import { useAuthStore } from '../../store/authStore';
import { useToastStore } from '../../store/toastStore';
import { useI18n, type TranslationKey } from '../../i18n';

const SIDEBAR_STORAGE_KEY = 'dagflow-sidebar-collapsed';

const NAV_GROUPS: {
  titleKey: TranslationKey;
  items: { path: string; menuKey: string; labelKey: TranslationKey; icon: typeof LayoutList }[];
}[] = [
  {
    titleKey: 'nav.group.orchestration',
    items: [
      { path: '/flows', menuKey: 'flows', labelKey: 'nav.flows', icon: LayoutList },
      { path: '/executions', menuKey: 'executions', labelKey: 'nav.executions', icon: Play },
      { path: '/env-vars', menuKey: 'env_vars', labelKey: 'nav.envVars', icon: KeyRound },
    ],
  },
  {
    titleKey: 'nav.group.observability',
    items: [
      { path: '/monitor', menuKey: 'monitor', labelKey: 'nav.monitor', icon: Activity },
      { path: '/nodes', menuKey: 'nodes', labelKey: 'nav.nodes', icon: Server },
      { path: '/protocols', menuKey: 'protocols', labelKey: 'nav.protocols', icon: Plug },
    ],
  },
];

function readInitialCollapsed(): boolean {
  try {
    return localStorage.getItem(SIDEBAR_STORAGE_KEY) === 'true';
  } catch {
    return false;
  }
}

export default function Layout() {
  const location = useLocation();
  const navigate = useNavigate();
  const { theme, toggleTheme } = useTheme();
  const { locale, toggleLocale, t } = useI18n();
  const { config, user, principal, groups, activeGroupID, setActiveGroup, logout } = useAuthStore();
  const addToast = useToastStore((s) => s.addToast);

  const [groupMenuOpen, setGroupMenuOpen] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [cmdOpen, setCmdOpen] = useState(false);
  const [collapsed, setCollapsed] = useState<boolean>(readInitialCollapsed);
  const groupDropdownRef = useRef<HTMLDivElement>(null);

  const toggleCollapsed = useCallback(() => {
    setCollapsed((prev) => {
      const next = !prev;
      try {
        localStorage.setItem(SIDEBAR_STORAGE_KEY, String(next));
      } catch {
        // Ignore storage errors.
      }
      return next;
    });
  }, []);

  useEffect(() => {
    const handleGlobalKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setCmdOpen((o) => !o);
      }
    };
    window.addEventListener('keydown', handleGlobalKey);
    return () => window.removeEventListener('keydown', handleGlobalKey);
  }, []);

  useEffect(() => {
    if (!groupMenuOpen) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (groupDropdownRef.current && !groupDropdownRef.current.contains(e.target as Node)) {
        setGroupMenuOpen(false);
      }
    };
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setGroupMenuOpen(false);
    };
    document.addEventListener('mousedown', handleClickOutside);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('mousedown', handleClickOutside);
      document.removeEventListener('keydown', handleKeyDown);
    };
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
    : t('nav.allGroups');

  const handleGroupChange = async (groupID: string) => {
    setGroupMenuOpen(false);
    if (groupID === activeGroupID) return;
    try {
      await setActiveGroup(groupID);
      window.location.reload();
    } catch (err) {
      addToast('error', err instanceof Error ? err.message : t('nav.switchGroupFailed'));
    }
  };

  const handleLogout = async () => {
    await logout();
    navigate('/login', { replace: true });
  };

  const userInitial = (user?.displayName || user?.username || 'A').slice(0, 1).toUpperCase();
  const langToggleTitle = locale === 'zh' ? t('lang.switchToEn') : t('lang.switchToZh');

  const renderSidebarContent = (isMobile: boolean) => {
    const isCompact = !isMobile && collapsed;

    return (
      <>
        <div className="flex flex-col min-h-0 flex-1">
          {/* Brand Header */}
          <div
            className={`${isCompact ? 'px-2 justify-center' : 'px-4 justify-between'} h-14 flex items-center flex-shrink-0`}
            style={{ borderBottom: '1px solid var(--border-subtle)' }}
          >
            <Link
              to="/flows"
              className="flex items-center gap-2.5 min-w-0"
              title="DAGFlow"
            >
              <div
                className="w-8 h-8 rounded-[var(--radius-md)] flex items-center justify-center flex-shrink-0"
                style={{ background: 'var(--accent-subtle)' }}
              >
                <BrandLogo size={23} />
              </div>
              {!isCompact && (
                <span
                  className="text-[15px] font-semibold tracking-[-0.02em]"
                  style={{ color: 'var(--text-primary)' }}
                >
                  DAGFlow
                </span>
              )}
            </Link>

            {!isCompact && (
              <div className="flex items-center gap-1.5">
                <span
                  className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-[var(--radius-sm)] text-[11px] font-medium"
                  style={{
                    background: 'var(--success-subtle)',
                    color: 'var(--success)',
                  }}
                  title={t('nav.engineOnlineTitle')}
                >
                  <span className="w-1.5 h-1.5 rounded-full" style={{ background: 'var(--success)' }} />
                  {t('nav.engineOnline')}
                </span>
                {isMobile ? (
                  <button
                    type="button"
                    onClick={() => setMobileNavOpen(false)}
                    className="icon-btn p-1"
                    aria-label={t('nav.closeNav')}
                  >
                    <X size={16} />
                  </button>
                ) : (
                  <button
                    type="button"
                    onClick={toggleCollapsed}
                    className="icon-btn p-1"
                    title={t('sidebar.collapse')}
                    aria-label={t('sidebar.collapse')}
                  >
                    <PanelLeftClose size={15} />
                  </button>
                )}
              </div>
            )}
          </div>

          {/* Expand Button when collapsed */}
          {isCompact && (
            <div className="px-2 pt-2.5 flex justify-center">
              <button
                type="button"
                onClick={toggleCollapsed}
                className="icon-btn w-9 h-8"
                title={t('sidebar.expand')}
                aria-label={t('sidebar.expand')}
              >
                <PanelLeftOpen size={15} />
              </button>
            </div>
          )}

          {/* Quick Command Palette Trigger */}
          <div className={`${isCompact ? 'px-2 pt-2' : 'px-3 pt-3'}`}>
            <button
              type="button"
              onClick={() => setCmdOpen(true)}
              className={`w-full flex items-center ${isCompact ? 'justify-center px-0 h-8' : 'justify-between px-2.5 h-8'} rounded-[var(--radius-md)] text-xs transition-colors cursor-pointer hover:bg-[var(--bg-hover)]`}
              style={{
                background: 'var(--bg-primary)',
                border: '1px solid var(--border-subtle)',
                color: 'var(--text-muted)',
              }}
              title={`${t('cmdk.trigger')} (⌘K)`}
              aria-label={t('cmdk.trigger')}
            >
              <span className="flex items-center gap-2 min-w-0">
                <Search size={13} className="flex-shrink-0" />
                {!isCompact && <span className="truncate">{t('cmdk.trigger')}</span>}
              </span>
              {!isCompact && (
                <kbd
                  className="text-[10px] font-mono px-1.5 py-0.5 rounded-[4px]"
                  style={{
                    background: 'var(--bg-secondary)',
                    border: '1px solid var(--border-subtle)',
                    color: 'var(--text-muted)',
                  }}
                >
                  ⌘K
                </kbd>
              )}
            </button>
          </div>

          {/* Workspace / Group Switcher */}
          {config.authEnabled && principal && !isCompact && (
            <div className="px-3 pt-2.5 pb-1 relative" ref={groupDropdownRef}>
              <button
                type="button"
                onClick={() => setGroupMenuOpen((o) => !o)}
                aria-haspopup="listbox"
                aria-expanded={groupMenuOpen}
                className="w-full flex items-center justify-between gap-2 px-2.5 py-2 rounded-[var(--radius-md)] text-left cursor-pointer transition-colors"
                style={{
                  background: 'var(--bg-primary)',
                  border: `1px solid ${groupMenuOpen ? 'var(--accent-border)' : 'var(--border-subtle)'}`,
                }}
              >
                <div className="flex items-center gap-2 min-w-0">
                  <div
                    className="w-6 h-6 rounded-[var(--radius-sm)] flex items-center justify-center flex-shrink-0"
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
                    <div className="text-[11px] truncate" style={{ color: 'var(--text-muted)' }}>
                      {activeGroupID ? activeGroupObj?.code || t('nav.currentGroup') : t('nav.globalView')}
                    </div>
                  </div>
                </div>
                <ChevronsUpDown size={14} className="flex-shrink-0" style={{ color: 'var(--text-muted)' }} />
              </button>

              {groupMenuOpen && (
                <div
                  className="absolute left-3 right-3 top-full mt-1 py-1.5 rounded-[var(--radius-lg)] z-50 max-h-64 overflow-y-auto"
                  style={{
                    background: 'var(--bg-elevated)',
                    border: '1px solid var(--border-default)',
                    boxShadow: 'var(--shadow-lg)',
                  }}
                >
                  <div className="px-3 py-1 text-[11px] font-medium" style={{ color: 'var(--text-muted)' }}>
                    {t('nav.switchGroup')}
                  </div>

                  {principal.isSuperAdmin && (
                    <button
                      type="button"
                      onClick={() => handleGroupChange('')}
                      className="w-full flex items-center justify-between px-3 py-2 text-xs cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
                      style={{
                        background: !activeGroupID ? 'var(--accent-subtle)' : 'transparent',
                        color: !activeGroupID ? 'var(--accent-primary)' : 'var(--text-primary)',
                      }}
                    >
                      <span className="flex items-center gap-2 truncate">
                        <Globe size={13} />
                        <span className="truncate">{t('nav.allGroups')}</span>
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
                        className="w-full flex items-center justify-between px-3 py-2 text-xs cursor-pointer transition-colors hover:bg-[var(--bg-hover)]"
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
          <nav className={`${isCompact ? 'px-2' : 'px-3'} py-4 space-y-5 overflow-y-auto flex-1`}>
            {visibleGroups.map((group) => (
              <div key={group.titleKey}>
                {!isCompact && (
                  <div
                    className="px-3 mb-1.5 text-[11px] font-medium"
                    style={{ color: 'var(--text-muted)' }}
                  >
                    {t(group.titleKey)}
                  </div>
                )}
                <div className="space-y-0.5">
                  {group.items.map(({ path, labelKey, icon: Icon }) => {
                    const active = isActive(path);
                    const label = t(labelKey);
                    return (
                      <Link
                        key={path}
                        to={path}
                        data-active={active}
                        className={`nav-item ${isCompact ? 'justify-center !px-0' : ''}`}
                        title={isCompact ? label : undefined}
                        aria-label={isCompact ? label : undefined}
                        onClick={() => setMobileNavOpen(false)}
                      >
                        <Icon size={16} strokeWidth={active ? 2.1 : 1.75} />
                        {!isCompact && <span>{label}</span>}
                      </Link>
                    );
                  })}
                </div>
              </div>
            ))}

            {config.authEnabled && principal?.isSuperAdmin && (
              <div>
                {!isCompact && (
                  <div
                    className="px-3 mb-1.5 text-[11px] font-medium"
                    style={{ color: 'var(--text-muted)' }}
                  >
                    {t('nav.group.system')}
                  </div>
                )}
                <Link
                  to="/access-control"
                  data-active={isActive('/access-control')}
                  className={`nav-item ${isCompact ? 'justify-center !px-0' : ''}`}
                  title={isCompact ? t('nav.accessControl') : undefined}
                  aria-label={isCompact ? t('nav.accessControl') : undefined}
                  onClick={() => setMobileNavOpen(false)}
                >
                  <Shield size={16} strokeWidth={isActive('/access-control') ? 2.1 : 1.75} />
                  {!isCompact && <span>{t('nav.accessControl')}</span>}
                </Link>
              </div>
            )}
          </nav>
        </div>

        {/* Bottom User Profile, Language & Theme Bar */}
        <div className={`${isCompact ? 'p-2' : 'p-3'} space-y-2`} style={{ borderTop: '1px solid var(--border-subtle)' }}>
          {isCompact ? (
            <div className="flex flex-col items-center gap-1.5">
              <button
                type="button"
                onClick={toggleLocale}
                className="icon-btn w-9 h-8 text-[11px] font-medium"
                title={langToggleTitle}
                aria-label={langToggleTitle}
              >
                {t('lang.shortLabel')}
              </button>
              <button
                type="button"
                onClick={toggleTheme}
                className="icon-btn w-9 h-8"
                title={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
                aria-label={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
              >
                {theme === 'light' ? <Moon size={15} /> : <Sun size={15} />}
              </button>
              {config.authEnabled && user && (
                <button
                  type="button"
                  onClick={handleLogout}
                  className="icon-btn icon-btn-danger w-9 h-8"
                  title={t('nav.logout')}
                  aria-label={t('nav.logout')}
                >
                  <LogOut size={14} />
                </button>
              )}
            </div>
          ) : config.authEnabled && user ? (
            <div
              className="flex items-center justify-between gap-2 px-2.5 py-2 rounded-[var(--radius-md)]"
              style={{
                background: 'var(--bg-primary)',
                border: '1px solid var(--border-subtle)',
              }}
            >
              <div className="flex items-center gap-2.5 min-w-0">
                <div
                  className="w-7 h-7 rounded-[var(--radius-sm)] flex items-center justify-center text-xs font-semibold flex-shrink-0"
                  style={{
                    background: 'var(--accent-subtle)',
                    color: 'var(--accent-primary)',
                  }}
                >
                  {userInitial}
                </div>
                <div className="min-w-0">
                  <div
                    className="text-xs font-medium truncate"
                    style={{ color: 'var(--text-primary)' }}
                    title={user.username}
                  >
                    {user.displayName || user.username}
                  </div>
                  <div className="text-[11px] truncate" style={{ color: 'var(--text-muted)' }}>
                    {user.isSuperAdmin === 1 ? t('nav.superAdmin') : `@${user.username}`}
                  </div>
                </div>
              </div>

              <div className="flex items-center gap-0.5 flex-shrink-0">
                <button
                  type="button"
                  onClick={toggleLocale}
                  className="icon-btn px-1.5 h-7 text-[11px] font-medium"
                  title={langToggleTitle}
                  aria-label={langToggleTitle}
                >
                  {t('lang.shortLabel')}
                </button>
                <button
                  type="button"
                  onClick={toggleTheme}
                  className="icon-btn p-1.5"
                  title={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
                  aria-label={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
                >
                  {theme === 'light' ? <Moon size={14} /> : <Sun size={14} />}
                </button>
                <button
                  type="button"
                  onClick={handleLogout}
                  className="icon-btn icon-btn-danger p-1.5"
                  title={t('nav.logout')}
                  aria-label={t('nav.logout')}
                >
                  <LogOut size={14} />
                </button>
              </div>
            </div>
          ) : (
            <div className="flex items-center gap-1.5">
              <button
                type="button"
                onClick={toggleTheme}
                className="flex-1 flex items-center gap-2 px-3 py-2 rounded-[var(--radius-md)] text-xs font-medium transition-colors cursor-pointer hover:bg-[var(--bg-hover)]"
                style={{ color: 'var(--text-secondary)' }}
                title={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
              >
                {theme === 'light' ? <Moon size={15} /> : <Sun size={15} />}
                <span>{theme === 'light' ? t('theme.darkMode') : t('theme.lightMode')}</span>
              </button>
              <button
                type="button"
                onClick={toggleLocale}
                className="icon-btn px-2.5 h-8 gap-1 text-xs font-medium"
                style={{ border: '1px solid var(--border-subtle)' }}
                title={langToggleTitle}
                aria-label={langToggleTitle}
              >
                <Languages size={13} />
                <span>{t('lang.shortLabel')}</span>
              </button>
            </div>
          )}
        </div>
      </>
    );
  };

  return (
    <div className="flex h-screen w-screen overflow-hidden" style={{ background: 'var(--bg-primary)' }}>
      {/* Desktop Collapsible Sidebar */}
      <aside
        className={`hidden lg:flex flex-shrink-0 flex-col justify-between select-none transition-[width] duration-200 ${collapsed ? 'w-[64px]' : 'w-60'}`}
        style={{
          background: 'var(--bg-sidebar)',
          borderRight: '1px solid var(--border-subtle)',
        }}
      >
        {renderSidebarContent(false)}
      </aside>

      {/* Mobile Drawer */}
      {mobileNavOpen && (
        <div
          className="fixed inset-0 z-50 lg:hidden flex"
          style={{ background: 'var(--overlay-bg)' }}
          onClick={() => setMobileNavOpen(false)}
        >
          <aside
            className="w-64 max-w-[82vw] h-full flex flex-col justify-between select-none"
            style={{
              background: 'var(--bg-sidebar)',
              borderRight: '1px solid var(--border-subtle)',
              boxShadow: 'var(--shadow-lg)',
            }}
            onClick={(e) => e.stopPropagation()}
          >
            {renderSidebarContent(true)}
          </aside>
        </div>
      )}

      {/* Main Content */}
      <div className="flex-1 h-full min-w-0 flex flex-col overflow-hidden">
        {/* Mobile Top Bar */}
        <header
          className="lg:hidden h-12 px-4 flex items-center justify-between flex-shrink-0"
          style={{
            background: 'var(--bg-sidebar)',
            borderBottom: '1px solid var(--border-subtle)',
          }}
        >
          <div className="flex items-center gap-2.5">
            <button
              type="button"
              onClick={() => setMobileNavOpen(true)}
              className="icon-btn p-1.5 -ml-1.5"
              aria-label={t('nav.openNav')}
            >
              <Menu size={18} />
            </button>
            <BrandLogo size={21} />
            <span className="text-sm font-semibold tracking-[-0.02em]" style={{ color: 'var(--text-primary)' }}>
              DAGFlow
            </span>
          </div>
          <div className="flex items-center gap-1">
            <button
              type="button"
              onClick={() => setCmdOpen(true)}
              className="icon-btn p-1.5"
              aria-label={t('cmdk.trigger')}
            >
              <Search size={15} />
            </button>
            <button
              type="button"
              onClick={toggleLocale}
              className="icon-btn px-2 h-8 text-xs font-medium"
              title={langToggleTitle}
              aria-label={langToggleTitle}
            >
              {t('lang.shortLabel')}
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              className="icon-btn p-1.5"
              aria-label={theme === 'light' ? t('theme.switchToDark') : t('theme.switchToLight')}
            >
              {theme === 'light' ? <Moon size={15} /> : <Sun size={15} />}
            </button>
          </div>
        </header>

        <main className="flex-1 min-h-0 min-w-0 overflow-auto">
          <Outlet />
        </main>
      </div>

      <CommandPalette
        open={cmdOpen}
        onClose={() => setCmdOpen(false)}
        onToggleSidebar={toggleCollapsed}
      />
    </div>
  );
}
