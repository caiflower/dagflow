import { lazy, Suspense, useEffect, type ReactNode } from 'react';
import { BrowserRouter, Routes, Route, Navigate } from 'react-router-dom';
import { ThemeProvider } from './components/ThemeProvider';
import { ErrorBoundary } from './components/ErrorBoundary';
import Layout from './components/layout/Layout';
import ToastProvider from './components/ui/Toast';
import { getFirstAccessibleRoute, useAuthStore } from './store/authStore';
import { useI18n } from './i18n';

const FlowListPage = lazy(() => import('./pages/FlowListPage'));
const FlowEditorPage = lazy(() => import('./pages/FlowEditorPage'));
const ExecutionPage = lazy(() => import('./pages/ExecutionPage'));
const ProtocolPage = lazy(() => import('./pages/ProtocolPage'));
const EnvVarPage = lazy(() => import('./pages/EnvVarPage'));
const NodeRegistryPage = lazy(() => import('./pages/NodeRegistryPage'));
const MonitorPage = lazy(() => import('./pages/MonitorPage'));
const LoginPage = lazy(() => import('./pages/LoginPage'));
const SSOCallbackPage = lazy(() => import('./pages/SSOCallbackPage'));
const AccessControlPage = lazy(() => import('./pages/AccessControlPage'));

function PageFallback() {
  const { t } = useI18n();
  return (
    <div className="flex items-center justify-center py-24 text-sm" style={{ color: 'var(--text-muted)' }}>
      {t('common.loading')}
    </div>
  );
}

function NoAccessPage() {
  const { t } = useI18n();
  return (
    <div className="flex flex-col items-center justify-center h-full p-8 text-center space-y-2">
      <h2 className="text-base font-medium" style={{ color: 'var(--text-primary)' }}>
        {t('app.noAccessTitle')}
      </h2>
      <p className="text-xs" style={{ color: 'var(--text-muted)' }}>
        {t('app.noAccessDesc')}
      </p>
    </div>
  );
}

function RequireAuth({ children }: { children: ReactNode }) {
  const { initialized, configError, config, token, bootstrap } = useAuthStore();
  const { t } = useI18n();
  if (!initialized) {
    return <PageFallback />;
  }
  if (configError) {
    return (
      <div className="flex flex-col items-center justify-center min-h-screen gap-4 p-6 text-center" style={{ background: 'var(--bg-primary)' }}>
        <p className="text-sm" style={{ color: 'var(--text-secondary)' }}>
          {configError}
        </p>
        <button
          type="button"
          onClick={() => bootstrap()}
          className="px-4 py-2 rounded-xl text-xs font-medium cursor-pointer"
          style={{ background: 'var(--accent-primary)', color: 'var(--accent-on-primary)' }}
        >
          {t('common.retry')}
        </button>
      </div>
    );
  }
  if (config.authEnabled && !token) {
    return <Navigate to="/login" replace />;
  }
  return <>{children}</>;
}

function RequireSuperAdmin({ children }: { children: ReactNode }) {
  const { config, principal } = useAuthStore();
  if (!config.authEnabled || !principal?.isSuperAdmin) {
    return <Navigate to={getFirstAccessibleRoute(principal)} replace />;
  }
  return <>{children}</>;
}

function RequireMenu({ menuKey, children }: { menuKey: string; children: ReactNode }) {
  const { config, principal } = useAuthStore();
  if (!config.authEnabled || !principal || principal.isSuperAdmin) {
    return <>{children}</>;
  }
  const menus = principal.menus || [];
  if (menus.includes('*') || menus.includes(menuKey)) {
    return <>{children}</>;
  }
  return <Navigate to={getFirstAccessibleRoute(principal)} replace />;
}

function PublicLoginRoute() {
  const { initialized, config, token, principal } = useAuthStore();
  if (!initialized) {
    return <PageFallback />;
  }
  if (!config.authEnabled) {
    return <Navigate to="/flows" replace />;
  }
  if (token && principal) {
    return <Navigate to={getFirstAccessibleRoute(principal)} replace />;
  }
  return <LoginPage />;
}

function DefaultLandingRedirect() {
  const { config, principal } = useAuthStore();
  if (!config.authEnabled) {
    return <Navigate to="/flows" replace />;
  }
  return <Navigate to={getFirstAccessibleRoute(principal)} replace />;
}

function AuthBootstrapper({ children }: { children: ReactNode }) {
  const bootstrap = useAuthStore((s) => s.bootstrap);
  const clearSession = useAuthStore((s) => s.clearSession);

  useEffect(() => {
    bootstrap();
    const onUnauthorized = () => {
      clearSession();
    };
    window.addEventListener('dagflow:unauthorized', onUnauthorized);
    return () => {
      window.removeEventListener('dagflow:unauthorized', onUnauthorized);
    };
  }, [bootstrap, clearSession]);

  return <>{children}</>;
}

export default function App() {
  return (
    <ErrorBoundary>
      <ThemeProvider>
        <BrowserRouter>
          <AuthBootstrapper>
            <Suspense fallback={<PageFallback />}>
              <Routes>
                <Route path="/login" element={<PublicLoginRoute />} />
                <Route path="/sso/callback" element={<SSOCallbackPage />} />
                <Route
                  element={
                    <RequireAuth>
                      <Layout />
                    </RequireAuth>
                  }
                >
                  <Route path="/" element={<DefaultLandingRedirect />} />
                  <Route path="/flows" element={<RequireMenu menuKey="flows"><FlowListPage /></RequireMenu>} />
                  <Route path="/flows/:id" element={<RequireMenu menuKey="flows"><FlowEditorPage /></RequireMenu>} />
                  <Route path="/executions" element={<RequireMenu menuKey="executions"><ExecutionPage /></RequireMenu>} />
                  <Route path="/protocols" element={<RequireMenu menuKey="protocols"><ProtocolPage /></RequireMenu>} />
                  <Route path="/env-vars" element={<RequireMenu menuKey="env_vars"><EnvVarPage /></RequireMenu>} />
                  <Route path="/nodes" element={<RequireMenu menuKey="nodes"><NodeRegistryPage /></RequireMenu>} />
                  <Route path="/monitor" element={<RequireMenu menuKey="monitor"><MonitorPage /></RequireMenu>} />
                  <Route path="/no-access" element={<NoAccessPage />} />
                  <Route
                    path="/access-control"
                    element={
                      <RequireSuperAdmin>
                        <AccessControlPage />
                      </RequireSuperAdmin>
                    }
                  />
                  <Route path="*" element={<DefaultLandingRedirect />} />
                </Route>
              </Routes>
            </Suspense>
          </AuthBootstrapper>
        </BrowserRouter>
        <ToastProvider />
      </ThemeProvider>
    </ErrorBoundary>
  );
}
