import { useEffect, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { getFirstAccessibleRoute, useAuthStore } from '../store/authStore';
import { translate, useI18n, useI18nStore } from '../i18n';

export default function SSOCallbackPage() {
  const [searchParams] = useSearchParams();
  const navigate = useNavigate();
  const completeSSO = useAuthStore((s) => s.completeSSO);
  const { t } = useI18n();
  const [error, setError] = useState('');
  const submittedRef = useRef(false);

  useEffect(() => {
    if (submittedRef.current) return;
    submittedRef.current = true;

    const code = searchParams.get('code') || '';
    const state = searchParams.get('state') || '';
    const locale = useI18nStore.getState().locale;
    if (!code || !state) {
      setError(translate(locale, 'sso.missingParams'));
      return;
    }

    const redirectUri = `${window.location.origin}/sso/callback`;
    completeSSO(code, state, redirectUri)
      .then(() => {
        const nextRoute = getFirstAccessibleRoute(useAuthStore.getState().principal);
        navigate(nextRoute, { replace: true });
      })
      .catch((err) => {
        setError(err instanceof Error ? err.message : translate(locale, 'sso.failed'));
      });
  }, [completeSSO, navigate, searchParams]);

  return (
    <div
      className="min-h-screen w-screen flex items-center justify-center p-4"
      style={{ background: 'var(--bg-primary)', color: 'var(--text-primary)' }}
    >
      <div
        className="w-full max-w-sm rounded-[var(--radius-lg)] p-6 text-center space-y-4"
        style={{ background: 'var(--bg-secondary)', border: '1px solid var(--border-subtle)' }}
      >
        {error ? (
          <>
            <p className="text-sm font-medium" style={{ color: 'var(--danger)' }}>
              {error}
            </p>
            <button
              type="button"
              onClick={() => navigate('/login', { replace: true })}
              className="px-4 py-2 rounded-[var(--radius-md)] text-xs font-medium cursor-pointer"
              style={{ background: 'var(--accent-primary)', color: 'var(--accent-on-primary)' }}
            >
              {t('sso.backToLogin')}
            </button>
          </>
        ) : (
          <p className="text-sm" style={{ color: 'var(--text-secondary)' }}>
            {t('sso.verifying')}
          </p>
        )}
      </div>
    </div>
  );
}
