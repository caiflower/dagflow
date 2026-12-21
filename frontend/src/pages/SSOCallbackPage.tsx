import { useEffect, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { getFirstAccessibleRoute, useAuthStore } from '../store/authStore';

export default function SSOCallbackPage() {
  const [searchParams] = useSearchParams();
  const navigate = useNavigate();
  const completeSSO = useAuthStore((s) => s.completeSSO);
  const [error, setError] = useState('');
  const submittedRef = useRef(false);

  useEffect(() => {
    // Prevent duplicate one-time code/state exchange under React StrictMode.
    if (submittedRef.current) return;
    submittedRef.current = true;

    const code = searchParams.get('code') || '';
    const state = searchParams.get('state') || '';
    if (!code || !state) {
      setError('缺少 SSO 回调参数（code 或 state）');
      return;
    }

    const redirectUri = `${window.location.origin}/sso/callback`;
    completeSSO(code, state, redirectUri)
      .then(() => {
        const nextRoute = getFirstAccessibleRoute(useAuthStore.getState().principal);
        navigate(nextRoute, { replace: true });
      })
      .catch((err) => {
        setError(err instanceof Error ? err.message : 'SSO 登录验证失败');
      });
  }, [completeSSO, navigate, searchParams]);

  return (
    <div
      className="min-h-screen w-screen flex items-center justify-center p-4"
      style={{ background: 'var(--bg-primary)', color: 'var(--text-primary)' }}
    >
      <div
        className="w-full max-w-sm rounded-2xl p-6 text-center space-y-4"
        style={{ background: 'var(--bg-sidebar)', border: '1px solid var(--border-subtle)' }}
      >
        {error ? (
          <>
            <p className="text-sm font-medium" style={{ color: '#ef4444' }}>
              {error}
            </p>
            <button
              type="button"
              onClick={() => navigate('/login', { replace: true })}
              className="px-4 py-2 rounded-xl text-xs font-medium cursor-pointer"
              style={{ background: 'var(--accent-primary)', color: '#fff' }}
            >
              返回登录页
            </button>
          </>
        ) : (
          <p className="text-sm" style={{ color: 'var(--text-secondary)' }}>
            正在完成 SSO 认证，请稍候...
          </p>
        )}
      </div>
    </div>
  );
}
