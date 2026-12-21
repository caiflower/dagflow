import { Link, Outlet, useLocation } from 'react-router-dom';
import {
  Activity,
  LayoutList,
  Moon,
  Play,
  Plug,
  Server,
  Sun,
  Workflow,
} from 'lucide-react';
import { useTheme } from '../themeContext';

const NAV_GROUPS = [
  {
    title: '编排',
    items: [
      { path: '/flows', label: 'Flows', icon: LayoutList },
      { path: '/executions', label: '执行记录', icon: Play },
    ],
  },
  {
    title: '观测与节点',
    items: [
      { path: '/monitor', label: '监控中心', icon: Activity },
      { path: '/nodes', label: '节点管理', icon: Server },
      { path: '/protocols', label: '协议注册', icon: Plug },
    ],
  },
];

export default function Layout() {
  const location = useLocation();
  const { theme, toggleTheme } = useTheme();

  const isActive = (path: string) => location.pathname.startsWith(path);

  return (
    <div className="flex h-screen w-screen overflow-hidden" style={{ background: 'var(--bg-primary)' }}>
      {/* Left Navigation Sidebar — Google AI Studio Tonal Style */}
      <aside
        className="w-56 flex-shrink-0 flex flex-col justify-between select-none"
        style={{
          background: 'var(--bg-sidebar)',
          borderRight: '1px solid var(--border-subtle)',
        }}
      >
        <div>
          {/* Brand Header */}
          <div className="px-4 h-14 flex items-center gap-2.5">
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

          {/* Pill Navigation */}
          <nav className="px-3 py-2 space-y-5">
            {NAV_GROUPS.map((group) => (
              <div key={group.title}>
                <div
                  className="px-3 mb-1.5 text-[11px] font-medium"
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
                        className="flex items-center gap-2.5 px-3.5 py-2 text-[13px] font-medium rounded-full transition-colors duration-150"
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
          </nav>
        </div>

        {/* Bottom Controls */}
        <div className="p-3 space-y-1.5" style={{ borderTop: '1px solid var(--border-subtle)' }}>
          <div className="flex items-center justify-between px-3 py-1.5 text-xs">
            <span className="flex items-center gap-2" style={{ color: 'var(--text-muted)' }}>
              <span className="w-2 h-2 rounded-full" style={{ background: 'var(--success)' }} />
              引擎在线
            </span>
          </div>

          <button
            onClick={toggleTheme}
            className="w-full flex items-center justify-between px-3.5 py-2 rounded-full text-xs font-medium transition-colors cursor-pointer"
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
        </div>
      </aside>

      {/* Main Content — direct flex-1 h-full so full-height views like FlowEditorPage never collapse */}
      <main className="flex-1 h-full min-w-0 overflow-auto">
        <Outlet />
      </main>
    </div>
  );
}
