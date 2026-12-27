import { Component, type ErrorInfo, type ReactNode } from 'react';
import { translate, useI18nStore } from '../i18n';

interface Props {
  children: ReactNode;
}

interface State {
  hasError: boolean;
  message: string;
}

export class ErrorBoundary extends Component<Props, State> {
  state: State = { hasError: false, message: '' };

  static getDerivedStateFromError(error: Error): State {
    return { hasError: true, message: error.message || 'Unexpected rendering error' };
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error('Unhandled UI error:', error, info);
  }

  render() {
    if (this.state.hasError) {
      const locale = useI18nStore.getState().locale;
      return (
        <div className="min-h-screen flex items-center justify-center p-6" style={{ background: 'var(--bg-primary)' }}>
          <div
            className="max-w-md w-full rounded-[var(--radius-lg)] p-6 space-y-3 text-center"
            style={{ background: 'var(--bg-secondary)', border: '1px solid var(--border-default)' }}
          >
            <h2 className="text-base font-semibold" style={{ color: 'var(--text-primary)' }}>
              {translate(locale, 'errorBoundary.title')}
            </h2>
            <p className="text-xs font-mono break-all" style={{ color: 'var(--text-muted)' }}>
              {this.state.message}
            </p>
            <button
              className="px-4 py-1.5 text-xs font-medium rounded-[var(--radius-md)]"
              style={{ background: 'var(--accent-primary)', color: '#fff', cursor: 'pointer' }}
              onClick={() => window.location.reload()}
            >
              {translate(locale, 'errorBoundary.reload')}
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
