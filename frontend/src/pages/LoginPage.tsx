import { useState, type FormEvent } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  ArrowRight,
  Eye,
  EyeOff,
  LogIn,
  Moon,
  ShieldCheck,
  Sun,
  Workflow,
} from 'lucide-react';
import { authApi } from '../api/auth';
import { useTheme } from '../components/themeContext';
import { getFirstAccessibleRoute, useAuthStore } from '../store/authStore';

export default function LoginPage() {
  const navigate = useNavigate();
  const { theme, toggleTheme } = useTheme();
  const { config, loginWithPassword, loginWithSSOHeader } = useAuthStore();

  const [username, setUsername] = useState('admin');
  const [password, setPassword] = useState('');
  const [showPassword, setShowPassword] = useState(false);
  const [loading, setLoading] = useState(false);
  const [ssoLoading, setSsoLoading] = useState(false);
  const [error, setError] = useState('');

  const isDark = theme === 'dark';

  const palette = isDark
    ? {
        pageBg: '#22211F',
        cardBg: '#2A2926',
        inputBg: '#1C1B19',
        border: 'rgba(255, 255, 255, 0.1)',
        borderStrong: 'rgba(255, 255, 255, 0.18)',
        textPrimary: '#F5F4EF',
        textSecondary: '#B8B5AC',
        textMuted: '#8B8880',
        brandAccent: '#D97757',
        brandSoft: 'rgba(217, 119, 87, 0.16)',
        btnPrimaryBg: '#F5F4EF',
        btnPrimaryText: '#141413',
        ssoBtnBg: '#1C1B19',
        ssoBtnText: '#F5F4EF',
      }
    : {
        pageBg: '#F0EEE6',
        cardBg: '#FFFFFF',
        inputBg: '#FAF9F5',
        border: 'rgba(20, 20, 19, 0.08)',
        borderStrong: 'rgba(20, 20, 19, 0.18)',
        textPrimary: '#141413',
        textSecondary: '#52514D',
        textMuted: '#7A7872',
        brandAccent: '#D97757',
        brandSoft: 'rgba(217, 119, 87, 0.12)',
        btnPrimaryBg: '#141413',
        btnPrimaryText: '#FAF9F5',
        ssoBtnBg: '#FFFFFF',
        ssoBtnText: '#141413',
      };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setLoading(true);
    try {
      await loginWithPassword(username.trim(), password);
      navigate(getFirstAccessibleRoute(useAuthStore.getState().principal), { replace: true });
    } catch (err) {
      setError(err instanceof Error ? err.message : '登录失败，请检查账号或密码');
    } finally {
      setLoading(false);
    }
  };

  const handleSSO = async () => {
    setError('');
    setSsoLoading(true);
    try {
      if (config.ssoHeaderMode) {
        await loginWithSSOHeader();
        navigate(getFirstAccessibleRoute(useAuthStore.getState().principal), { replace: true });
        return;
      }
      const redirectUri = `${window.location.origin}/sso/callback`;
      const { authUrl } = await authApi.ssoStart(redirectUri);
      window.location.href = authUrl;
    } catch (err) {
      setError(err instanceof Error ? err.message : 'SSO 登录发起失败');
      setSsoLoading(false);
    }
  };

  return (
    <div
      className="min-h-screen w-screen flex flex-col justify-between px-6 py-6 sm:px-10 sm:py-8 relative overflow-hidden"
      style={{ background: palette.pageBg, color: palette.textPrimary }}
    >
      {/* Subtle Warm Radial Glow */}
      <div
        className="pointer-events-none absolute -top-32 -right-32 w-[480px] h-[480px] rounded-full blur-3xl opacity-35"
        style={{ background: palette.brandAccent }}
      />
      <div
        className="pointer-events-none absolute -bottom-40 -left-32 w-[420px] h-[420px] rounded-full blur-3xl opacity-20"
        style={{ background: palette.brandAccent }}
      />

      {/* Top Bar */}
      <header className="relative z-10 flex items-center justify-between">
        <div className="flex items-center gap-2.5">
          <div
            className="w-8 h-8 rounded-xl flex items-center justify-center"
            style={{ background: palette.brandSoft, color: palette.brandAccent }}
          >
            <Workflow size={18} strokeWidth={2.2} />
          </div>
          <span className="text-[17px] font-semibold tracking-tight">DAGFlow</span>
        </div>

        <button
          type="button"
          onClick={toggleTheme}
          className="p-2 rounded-full cursor-pointer transition-opacity hover:opacity-80"
          style={{
            background: palette.cardBg,
            color: palette.textSecondary,
            border: `1px solid ${palette.border}`,
          }}
          title={isDark ? '切换浅色模式' : '切换深色模式'}
        >
          {isDark ? <Sun size={15} /> : <Moon size={15} />}
        </button>
      </header>

      {/* Centered Login Core */}
      <main className="relative z-10 w-full max-w-[400px] mx-auto my-auto py-8 space-y-6">
        <div className="space-y-2 text-center">
          <h1
            className="text-3xl font-normal tracking-tight"
            style={{
              fontFamily: 'Georgia, "Noto Serif SC", "Songti SC", serif',
              color: palette.textPrimary,
            }}
          >
            登录 DAGFlow
          </h1>
          <p className="text-sm" style={{ color: palette.textSecondary }}>
            使用管理员账号或企业 SSO 继续
          </p>
        </div>

        <div
          className="rounded-2xl p-6 sm:p-7 space-y-5"
          style={{
            background: palette.cardBg,
            border: `1px solid ${palette.border}`,
            boxShadow: isDark
              ? '0 16px 40px rgba(0, 0, 0, 0.35)'
              : '0 14px 36px rgba(20, 20, 19, 0.06)',
          }}
        >
          {config.ssoEnabled && (
            <>
              <button
                type="button"
                onClick={handleSSO}
                disabled={ssoLoading}
                className="w-full h-11 px-4 rounded-xl text-sm font-medium flex items-center justify-center gap-2.5 cursor-pointer transition-opacity hover:opacity-90 disabled:opacity-60"
                style={{
                  background: palette.ssoBtnBg,
                  color: palette.ssoBtnText,
                  border: `1px solid ${palette.borderStrong}`,
                }}
              >
                {config.ssoHeaderMode ? (
                  <ShieldCheck size={16} style={{ color: palette.brandAccent }} />
                ) : (
                  <LogIn size={16} style={{ color: palette.brandAccent }} />
                )}
                <span>
                  {ssoLoading
                    ? '正在跳转认证...'
                    : `使用 ${config.ssoDisplayName || 'SSO 单点登录'} 继续`}
                </span>
              </button>

              <div className="flex items-center gap-3">
                <div className="h-px flex-1" style={{ background: palette.border }} />
                <span className="text-[11px]" style={{ color: palette.textMuted }}>
                  或使用管理员账号
                </span>
                <div className="h-px flex-1" style={{ background: palette.border }} />
              </div>
            </>
          )}

          {error && (
            <div
              className="px-3.5 py-2.5 rounded-xl text-xs leading-relaxed"
              style={{
                background: isDark ? 'rgba(239, 68, 68, 0.14)' : '#FEF2F2',
                color: isDark ? '#FCA5A5' : '#B91C1C',
                border: `1px solid ${isDark ? 'rgba(239, 68, 68, 0.3)' : '#FECACA'}`,
              }}
            >
              {error}
            </div>
          )}

          <form onSubmit={handleSubmit} className="space-y-4">
            <div className="space-y-1.5">
              <label className="block text-xs font-medium" style={{ color: palette.textSecondary }}>
                管理员账号
              </label>
              <input
                type="text"
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                required
                autoComplete="username"
                placeholder="admin"
                className="w-full h-11 px-3.5 rounded-xl text-sm outline-none transition-colors"
                style={{
                  background: palette.inputBg,
                  color: palette.textPrimary,
                  border: `1px solid ${palette.borderStrong}`,
                }}
              />
            </div>

            <div className="space-y-1.5">
              <label className="block text-xs font-medium" style={{ color: palette.textSecondary }}>
                密码
              </label>
              <div className="relative">
                <input
                  type={showPassword ? 'text' : 'password'}
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  required
                  autoComplete="current-password"
                  placeholder="输入管理员密码"
                  className="w-full h-11 pl-3.5 pr-10 rounded-xl text-sm outline-none transition-colors"
                  style={{
                    background: palette.inputBg,
                    color: palette.textPrimary,
                    border: `1px solid ${palette.borderStrong}`,
                  }}
                />
                <button
                  type="button"
                  onClick={() => setShowPassword((v) => !v)}
                  className="absolute right-3 top-1/2 -translate-y-1/2 cursor-pointer"
                  style={{ color: palette.textMuted }}
                  tabIndex={-1}
                  aria-label={showPassword ? '隐藏密码' : '显示密码'}
                >
                  {showPassword ? <EyeOff size={15} /> : <Eye size={15} />}
                </button>
              </div>
            </div>

            <button
              type="submit"
              disabled={loading}
              className="w-full h-11 px-4 rounded-xl text-sm font-medium flex items-center justify-center gap-2 cursor-pointer transition-opacity hover:opacity-90 disabled:opacity-60"
              style={{
                background: palette.btnPrimaryBg,
                color: palette.btnPrimaryText,
              }}
            >
              <span>{loading ? '正在验证...' : '登录'}</span>
              {!loading && <ArrowRight size={15} />}
            </button>
          </form>
        </div>
      </main>

      <div className="h-6" />
    </div>
  );
}
