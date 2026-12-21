import { lazy, Suspense } from 'react';
import { BrowserRouter, Routes, Route, Navigate } from 'react-router-dom';
import { ThemeProvider } from './components/ThemeProvider';
import { ErrorBoundary } from './components/ErrorBoundary';
import Layout from './components/layout/Layout';
import ToastProvider from './components/ui/Toast';

const FlowListPage = lazy(() => import('./pages/FlowListPage'));
const FlowEditorPage = lazy(() => import('./pages/FlowEditorPage'));
const ExecutionPage = lazy(() => import('./pages/ExecutionPage'));
const ProtocolPage = lazy(() => import('./pages/ProtocolPage'));
const NodeRegistryPage = lazy(() => import('./pages/NodeRegistryPage'));
const MonitorPage = lazy(() => import('./pages/MonitorPage'));

function PageFallback() {
  return (
    <div className="flex items-center justify-center py-24 text-sm" style={{ color: 'var(--text-muted)' }}>
      加载中...
    </div>
  );
}

export default function App() {
  return (
    <ErrorBoundary>
      <ThemeProvider>
        <BrowserRouter>
          <Suspense fallback={<PageFallback />}>
            <Routes>
              <Route element={<Layout />}>
                <Route path="/" element={<Navigate to="/flows" replace />} />
                <Route path="/flows" element={<FlowListPage />} />
                <Route path="/flows/:id" element={<FlowEditorPage />} />
                <Route path="/executions" element={<ExecutionPage />} />
                <Route path="/protocols" element={<ProtocolPage />} />
                <Route path="/nodes" element={<NodeRegistryPage />} />
                <Route path="/monitor" element={<MonitorPage />} />
                <Route path="*" element={<Navigate to="/flows" replace />} />
              </Route>
            </Routes>
          </Suspense>
        </BrowserRouter>
        <ToastProvider />
      </ThemeProvider>
    </ErrorBoundary>
  );
}
