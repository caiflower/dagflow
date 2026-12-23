import { useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  Activity,
  GitBranch,
  KeyRound,
  Languages,
  LayoutList,
  Moon,
  PanelLeft,
  Play,
  Plug,
  Search,
  Server,
  Shield,
  Sun,
} from 'lucide-react';
import { useTheme } from '../themeContext';
import { useI18n } from '../../i18n';
import { useAuthStore } from '../../store/authStore';
import { useFlowStore } from '../../store';

interface CommandItem {
  id: string;
  group: 'pages' | 'flows' | 'actions';
  label: string;
  subtitle?: string;
  keywords?: string;
  icon: React.ComponentType<{ size?: number }>;
  onSelect: () => void;
}

interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
  onToggleSidebar: () => void;
}

export default function CommandPalette({ open, onClose, onToggleSidebar }: CommandPaletteProps) {
  const navigate = useNavigate();
  const { theme, toggleTheme } = useTheme();
  const { toggleLocale, t } = useI18n();
  const { config, principal } = useAuthStore();
  const { flows, loadFlows } = useFlowStore();

  const [query, setQuery] = useState('');
  const [selectedIndex, setSelectedIndex] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (!open) return;
    if (flows.length === 0) {
      loadFlows(1, '').catch(() => {});
    }
    const timer = setTimeout(() => inputRef.current?.focus(), 20);
    return () => clearTimeout(timer);
  }, [open, flows.length, loadFlows]);

  const canAccess = (menuKey: string) => {
    if (!config.authEnabled) return true;
    if (!principal) return false;
    if (principal.isSuperAdmin) return true;
    return (principal.menus || []).includes(menuKey) || (principal.menus || []).includes('*');
  };

  const allItems = useMemo<CommandItem[]>(() => {
    const pages: CommandItem[] = [];
    const navDefs = [
      { path: '/flows', menuKey: 'flows', label: t('nav.flows'), keywords: 'flows workflows dag', icon: LayoutList },
      { path: '/executions', menuKey: 'executions', label: t('nav.executions'), keywords: 'executions runs tasks', icon: Play },
      { path: '/env-vars', menuKey: 'env_vars', label: t('nav.envVars'), keywords: 'env secrets variables', icon: KeyRound },
      { path: '/monitor', menuKey: 'monitor', label: t('nav.monitor'), keywords: 'monitor metrics charts', icon: Activity },
      { path: '/nodes', menuKey: 'nodes', label: t('nav.nodes'), keywords: 'nodes workers registry', icon: Server },
      { path: '/protocols', menuKey: 'protocols', label: t('nav.protocols'), keywords: 'protocols http grpc remotefunc', icon: Plug },
    ];
    for (const nav of navDefs) {
      if (canAccess(nav.menuKey)) {
        pages.push({
          id: `page-${nav.path}`,
          group: 'pages',
          label: nav.label,
          subtitle: nav.path,
          keywords: nav.keywords,
          icon: nav.icon,
          onSelect: () => {
            navigate(nav.path);
            onClose();
          },
        });
      }
    }
    if (config.authEnabled && principal?.isSuperAdmin) {
      pages.push({
        id: 'page-/access-control',
        group: 'pages',
        label: t('nav.accessControl'),
        subtitle: '/access-control',
        keywords: 'rbac users groups roles ak sk',
        icon: Shield,
        onSelect: () => {
          navigate('/access-control');
          onClose();
        },
      });
    }

    const flowItems: CommandItem[] = canAccess('flows')
      ? flows.slice(0, 12).map((f) => ({
          id: `flow-${f.id}`,
          group: 'flows' as const,
          label: f.name,
          subtitle: f.description || `v${f.version}`,
          keywords: `${f.id} ${f.description || ''}`,
          icon: GitBranch,
          onSelect: () => {
            navigate(`/flows/${f.id}`);
            onClose();
          },
        }))
      : [];

    const actions: CommandItem[] = [
      {
        id: 'action-theme',
        group: 'actions',
        label: t('cmdk.action.toggleTheme'),
        keywords: 'theme dark light mode',
        icon: theme === 'light' ? Moon : Sun,
        onSelect: () => {
          toggleTheme();
          onClose();
        },
      },
      {
        id: 'action-locale',
        group: 'actions',
        label: t('cmdk.action.toggleLocale'),
        keywords: 'language english chinese zh en i18n',
        icon: Languages,
        onSelect: () => {
          toggleLocale();
          onClose();
        },
      },
      {
        id: 'action-sidebar',
        group: 'actions',
        label: t('cmdk.action.toggleSidebar'),
        keywords: 'sidebar collapse expand',
        icon: PanelLeft,
        onSelect: () => {
          onToggleSidebar();
          onClose();
        },
      },
    ];

    return [...pages, ...flowItems, ...actions];
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [flows, config.authEnabled, principal, theme, t, navigate, onClose, toggleTheme, toggleLocale, onToggleSidebar]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return allItems;
    return allItems.filter(
      (item) =>
        item.label.toLowerCase().includes(q) ||
        (item.subtitle && item.subtitle.toLowerCase().includes(q)) ||
        (item.keywords && item.keywords.toLowerCase().includes(q)),
    );
  }, [allItems, query]);

  const safeIndex = filtered.length > 0 ? Math.min(selectedIndex, filtered.length - 1) : 0;

  useEffect(() => {
    if (!open) return;
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        onClose();
      } else if (e.key === 'ArrowDown') {
        e.preventDefault();
        setSelectedIndex((idx) => (filtered.length > 0 ? (idx + 1) % filtered.length : 0));
      } else if (e.key === 'ArrowUp') {
        e.preventDefault();
        setSelectedIndex((idx) => (filtered.length > 0 ? (idx - 1 + filtered.length) % filtered.length : 0));
      } else if (e.key === 'Enter' && filtered[safeIndex]) {
        e.preventDefault();
        filtered[safeIndex].onSelect();
      }
    };
    document.addEventListener('keydown', handleKeyDown);
    return () => document.removeEventListener('keydown', handleKeyDown);
  }, [open, filtered, safeIndex, onClose]);

  if (!open) return null;

  const groups: { key: CommandItem['group']; title: string }[] = [
    { key: 'pages', title: t('cmdk.group.pages') },
    { key: 'flows', title: t('cmdk.group.flows') },
    { key: 'actions', title: t('cmdk.group.actions') },
  ];

  let runningFlatIndex = -1;

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center pt-[14vh] px-4 animate-fade-in"
      style={{ background: 'var(--overlay-bg)', backdropFilter: 'blur(4px)' }}
      onClick={onClose}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-label={t('cmdk.placeholder')}
        className="w-full max-w-[540px] rounded-[var(--radius-lg)] overflow-hidden animate-scale-in"
        style={{
          background: 'var(--bg-elevated)',
          border: '1px solid var(--border-default)',
          boxShadow: 'var(--shadow-lg)',
        }}
        onClick={(e) => e.stopPropagation()}
      >
        {/* Search Input */}
        <div
          className="flex items-center gap-2.5 px-4 h-12"
          style={{ borderBottom: '1px solid var(--border-subtle)' }}
        >
          <Search size={16} style={{ color: 'var(--text-muted)' }} className="flex-shrink-0" />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setSelectedIndex(0);
            }}
            placeholder={t('cmdk.placeholder')}
            className="flex-1 bg-transparent text-sm outline-none"
            style={{ color: 'var(--text-primary)' }}
          />
          <kbd
            className="text-[11px] font-mono px-1.5 py-0.5 rounded-[var(--radius-sm)]"
            style={{
              background: 'var(--bg-tertiary)',
              color: 'var(--text-muted)',
              border: '1px solid var(--border-subtle)',
            }}
          >
            ESC
          </kbd>
        </div>

        {/* Results */}
        <div className="max-h-[360px] overflow-y-auto p-2 space-y-2">
          {filtered.length === 0 ? (
            <div className="py-10 text-center text-xs" style={{ color: 'var(--text-muted)' }}>
              {t('cmdk.empty')}
            </div>
          ) : (
            groups.map((grp) => {
              const items = filtered.filter((it) => it.group === grp.key);
              if (items.length === 0) return null;
              return (
                <div key={grp.key}>
                  <div
                    className="px-2.5 py-1 text-[11px] font-medium"
                    style={{ color: 'var(--text-muted)' }}
                  >
                    {grp.title}
                  </div>
                  <div className="space-y-0.5">
                    {items.map((item) => {
                      runningFlatIndex += 1;
                      const currentIdx = runningFlatIndex;
                      const active = currentIdx === safeIndex;
                      const Icon = item.icon;
                      return (
                        <button
                          key={item.id}
                          type="button"
                          onMouseEnter={() => setSelectedIndex(currentIdx)}
                          onClick={item.onSelect}
                          className="w-full flex items-center justify-between gap-3 px-2.5 py-2 rounded-[var(--radius-md)] text-left cursor-pointer transition-colors"
                          style={{
                            background: active ? 'var(--accent-subtle)' : 'transparent',
                            color: active ? 'var(--accent-primary)' : 'var(--text-primary)',
                          }}
                        >
                          <span className="flex items-center gap-2.5 min-w-0">
                            <Icon size={15} />
                            <span className="text-[13px] font-medium truncate">{item.label}</span>
                          </span>
                          {item.subtitle && (
                            <span
                              className="text-xs font-mono truncate max-w-[180px]"
                              style={{ color: 'var(--text-muted)' }}
                            >
                              {item.subtitle}
                            </span>
                          )}
                        </button>
                      );
                    })}
                  </div>
                </div>
              );
            })
          )}
        </div>

        {/* Footer Hints */}
        <div
          className="px-4 py-2 flex items-center gap-4 text-[11px]"
          style={{
            borderTop: '1px solid var(--border-subtle)',
            background: 'var(--bg-primary)',
            color: 'var(--text-muted)',
          }}
        >
          <span className="flex items-center gap-1">
            <kbd className="font-mono px-1 rounded bg-[var(--bg-tertiary)]">↑↓</kbd>
            {t('cmdk.hint.navigate')}
          </span>
          <span className="flex items-center gap-1">
            <kbd className="font-mono px-1 rounded bg-[var(--bg-tertiary)]">↵</kbd>
            {t('cmdk.hint.confirm')}
          </span>
          <span className="flex items-center gap-1">
            <kbd className="font-mono px-1 rounded bg-[var(--bg-tertiary)]">ESC</kbd>
            {t('cmdk.hint.close')}
          </span>
        </div>
      </div>
    </div>
  );
}
