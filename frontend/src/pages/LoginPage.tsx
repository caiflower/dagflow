import { useState, type FormEvent } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  Eye,
  EyeOff,
  Languages,
  LogIn,
  Moon,
  ShieldCheck,
  Sun,
} from 'lucide-react';
import BrandLogo from '../components/ui/BrandLogo';
import { authApi } from '../api/auth';
import { useTheme } from '../components/themeContext';
import { getFirstAccessibleRoute, useAuthStore } from '../store/authStore';
import { useI18n } from '../i18n';

function TopologyCanvas() {
  const { t } = useI18n();
  const monoFont = "'Geist Mono', 'SF Mono', Menlo, monospace";

  return (
    <svg
      viewBox="0 0 540 340"
      className="w-full max-w-[540px] h-auto select-none"
      fill="none"
      aria-hidden="true"
    >
      {/* Static topology edges */}
      <path
        d="M122 170 C162 170, 166 92, 204 92"
        stroke="var(--border-default)"
        strokeWidth="1.5"
      />
      <path
        d="M122 170 C162 170, 166 248, 204 248"
        stroke="var(--border-default)"
        strokeWidth="1.5"
      />
      <path
        d="M342 92 C378 92, 382 170, 418 170"
        stroke="var(--border-default)"
        strokeWidth="1.5"
      />
      <path
        d="M342 248 C378 248, 382 170, 418 170"
        stroke="var(--border-default)"
        strokeWidth="1.5"
      />

      {/* Active signal flow along critical path */}
      <path
        d="M122 170 C162 170, 166 92, 204 92"
        stroke="var(--accent-primary)"
        strokeWidth="2"
        className="animate-dag-signal"
      />
      <path
        d="M342 92 C378 92, 382 170, 418 170"
        stroke="var(--info)"
        strokeWidth="2"
        className="animate-dag-signal"
      />

      {/* Start node */}
      <g transform="translate(18, 143)">
        <rect
          width="104"
          height="54"
          rx="10"
          fill="var(--node-bg)"
          stroke="var(--border-default)"
          strokeWidth="1.2"
        />
        <circle cx="16" cy="27" r="4" fill="var(--success)" />
        <text
          x="28"
          y="23"
          fill="var(--text-primary)"
          fontSize="12.5"
          fontWeight="600"
          letterSpacing="-0.015em"
        >
          {t('login.node.start')}
        </text>
        <text
          x="28"
          y="40"
          fill="var(--text-secondary)"
          fontSize="11"
          fontWeight="500"
          fontFamily={monoFont}
          letterSpacing="-0.01em"
          style={{ fontVariantNumeric: 'tabular-nums' }}
        >
          start
        </text>
      </g>

      {/* Upper task node: RemoteFunc */}
      <g transform="translate(204, 60)">
        <rect
          width="138"
          height="64"
          rx="10"
          fill="var(--node-bg)"
          stroke="var(--accent-primary)"
          strokeWidth="1.5"
        />
        <circle cx="16" cy="24" r="4" fill="var(--accent-primary)" />
        <text
          x="28"
          y="28"
          fill="var(--text-primary)"
          fontSize="12.5"
          fontWeight="600"
          letterSpacing="-0.015em"
        >
          {t('login.node.infer')}
        </text>
        <text
          x="16"
          y="48"
          fill="var(--text-secondary)"
          fontSize="11"
          fontWeight="500"
          fontFamily={monoFont}
          letterSpacing="-0.01em"
          style={{ fontVariantNumeric: 'tabular-nums' }}
        >
          remoteFunc · 84ms
        </text>
      </g>

      {/* Lower task node: HTTP */}
      <g transform="translate(204, 216)">
        <rect
          width="138"
          height="64"
          rx="10"
          fill="var(--node-bg)"
          stroke="var(--border-default)"
          strokeWidth="1.2"
        />
        <circle cx="16" cy="24" r="4" fill="var(--info)" />
        <text
          x="28"
          y="28"
          fill="var(--text-primary)"
          fontSize="12.5"
          fontWeight="600"
          letterSpacing="-0.015em"
        >
          {t('login.node.validate')}
        </text>
        <text
          x="16"
          y="48"
          fill="var(--text-secondary)"
          fontSize="11"
          fontWeight="500"
          fontFamily={monoFont}
          letterSpacing="-0.01em"
          style={{ fontVariantNumeric: 'tabular-nums' }}
        >
          http · 22ms
        </text>
      </g>

      {/* End node */}
      <g transform="translate(418, 143)">
        <rect
          width="104"
          height="54"
          rx="10"
          fill="var(--node-bg)"
          stroke="var(--border-default)"
          strokeWidth="1.2"
        />
        <circle cx="16" cy="27" r="4" fill="var(--purple)" />
        <text
          x="28"
          y="23"
          fill="var(--text-primary)"
          fontSize="12.5"
          fontWeight="600"
          letterSpacing="-0.015em"
        >
          {t('login.node.end')}
        </text>
        <text
          x="28"
          y="40"
          fill="var(--text-secondary)"
          fontSize="11"
          fontWeight="500"
          fontFamily={monoFont}
          letterSpacing="-0.01em"
          style={{ fontVariantNumeric: 'tabular-nums' }}
        >
          end
        </text>
      </g>
    </svg>
  );
}

export default function LoginPage() {
  const navigate = useNavigate();
  const { theme, toggleTheme } = useTheme();
  const { locale, toggleLocale, t } = useI18n();
  const { config, loginWithPassword, loginWithSSOHeader } = useAuthStore();

  const [username, setUsername] = useState('admin');
  const [password, setPassword] = useState('');
  const [showPassword, setShowPassword] = useState(false);
  const [loading, setLoading] = useState(false);
  const [ssoLoading, setSsoLoading] = useState(false);
  const [error, setError] = useState('');

  const isDark = theme === 'dark';
  const langToggleTitle = locale === 'zh' ? t('lang.switchToEn') : t('lang.switchToZh');

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setLoading(true);
    try {
      await loginWithPassword(username.trim(), password);
      navigate(getFirstAccessibleRoute(useAuthStore.getState().principal), { replace: true });
    } catch (err) {
      setError(err instanceof Error ? err.message : t('login.invalidCredentials'));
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
      setError(err instanceof Error ? err.message : t('login.ssoStartFailed'));
      setSsoLoading(false);
    }
  };

  return (
    <div
      className="min-h-screen w-screen grid grid-cols-1 lg:grid-cols-12"
      style={{ background: 'var(--bg-primary)', color: 'var(--text-primary)' }}
    >
      {/* Left Architectural Topology Stage */}
      <section
        className="hidden lg:flex lg:col-span-7 flex-col justify-between p-10 xl:p-14 relative overflow-hidden"
        style={{
          background: 'var(--canvas-bg)',
          borderRight: '1px solid var(--border-subtle)',
          backgroundImage:
            'radial-gradient(var(--canvas-grid) 1px, transparent 1px)',
          backgroundSize: '20px 20px',
        }}
      >
        <div className="flex items-center gap-2.5">
          <div
            className="w-8 h-8 rounded-[var(--radius-md)] flex items-center justify-center"
            style={{ background: 'var(--accent-subtle)' }}
          >
            <BrandLogo size={23} />
          </div>
          <span className="text-base font-semibold tracking-[-0.02em]">DAGFlow</span>
        </div>

        <div className="my-auto py-8 flex flex-col items-start gap-8">
          <TopologyCanvas />

          <div className="max-w-[48ch] space-y-3">
            <h2
              className="text-[32px] xl:text-[36px] font-semibold leading-[1.18] tracking-[-0.03em]"
              style={{ color: 'var(--text-primary)' }}
            >
              {t('login.heroTitle')}
            </h2>
            <p
              className="text-[15px] leading-relaxed"
              style={{ color: 'var(--text-secondary)' }}
            >
              {t('login.heroDesc')}
            </p>
          </div>
        </div>

        <div className="flex items-center gap-6 text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
          <span>{t('login.feature.multiProtocol')}</span>
          <span>{t('login.feature.asyncCallback')}</span>
          <span>{t('login.feature.concurrency')}</span>
        </div>
      </section>

      {/* Right Authentication Panel */}
      <section
        className="lg:col-span-5 flex flex-col justify-between px-6 py-6 sm:px-10 sm:py-8"
        style={{ background: 'var(--bg-secondary)' }}
      >
        <header className="flex items-center justify-between">
          <div className="flex items-center gap-2.5 lg:invisible">
            <div
              className="w-8 h-8 rounded-[var(--radius-md)] flex items-center justify-center"
              style={{ background: 'var(--accent-subtle)' }}
            >
              <BrandLogo size={21} />
            </div>
            <span className="text-[15px] font-semibold tracking-[-0.02em]">DAGFlow</span>
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={toggleLocale}
              className="icon-btn px-2.5 h-8 gap-1.5 text-xs font-medium"
              style={{ border: '1px solid var(--border-subtle)' }}
              title={langToggleTitle}
              aria-label={langToggleTitle}
            >
              <Languages size={14} />
              <span>{t('lang.shortLabel')}</span>
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              className="icon-btn w-8 h-8"
              style={{ border: '1px solid var(--border-subtle)' }}
              title={isDark ? t('theme.switchToLight') : t('theme.switchToDark')}
              aria-label={isDark ? t('theme.switchToLight') : t('theme.switchToDark')}
            >
              {isDark ? <Sun size={15} /> : <Moon size={15} />}
            </button>
          </div>
        </header>

        <main className="w-full max-w-[360px] mx-auto my-auto py-10 space-y-6">
          <div className="space-y-2">
            <h1
              className="text-[24px] font-semibold leading-tight tracking-[-0.025em]"
              style={{ color: 'var(--text-primary)' }}
            >
              {t('login.title')}
            </h1>
            <p className="text-[14px] leading-relaxed" style={{ color: 'var(--text-secondary)' }}>
              {t('login.subtitle')}
            </p>
          </div>

          {config.ssoEnabled && (
            <div className="space-y-4">
              <button
                type="button"
                onClick={handleSSO}
                disabled={ssoLoading}
                className="w-full h-10 px-4 rounded-[var(--radius-md)] text-sm font-medium flex items-center justify-center gap-2 cursor-pointer transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-50"
                style={{
                  background: 'var(--bg-primary)',
                  color: 'var(--text-primary)',
                  border: '1px solid var(--border-default)',
                }}
              >
                {config.ssoHeaderMode ? (
                  <ShieldCheck size={16} style={{ color: 'var(--accent-primary)' }} />
                ) : (
                  <LogIn size={16} style={{ color: 'var(--accent-primary)' }} />
                )}
                <span>
                  {ssoLoading
                    ? t('login.ssoRedirecting')
                    : t('login.ssoContinue', { name: config.ssoDisplayName || t('login.ssoDefaultName') })}
                </span>
              </button>

              <div className="flex items-center gap-3">
                <div className="h-px flex-1" style={{ background: 'var(--border-subtle)' }} />
                <span className="text-xs" style={{ color: 'var(--text-muted)' }}>
                  {t('login.orPassword')}
                </span>
                <div className="h-px flex-1" style={{ background: 'var(--border-subtle)' }} />
              </div>
            </div>
          )}

          {error && (
            <div
              role="alert"
              className="px-3.5 py-2.5 rounded-[var(--radius-md)] text-xs leading-relaxed"
              style={{
                background: 'var(--danger-subtle)',
                color: 'var(--danger)',
              }}
            >
              {error}
            </div>
          )}

          <form onSubmit={handleSubmit} className="space-y-4">
            <div className="space-y-[6px]">
              <label
                htmlFor="login-username"
                className="block text-[13px] font-medium"
                style={{ color: 'var(--text-label)' }}
              >
                {t('login.usernameLabel')}
              </label>
              <input
                id="login-username"
                type="text"
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                required
                autoComplete="username"
                placeholder="admin"
                className="w-full h-10 px-3 rounded-[var(--radius-md)] text-sm outline-none transition-colors border focus:border-[var(--accent-primary)] focus:ring-2 focus:ring-[var(--accent-primary)]/20"
                style={{
                  background: 'var(--bg-input)',
                  color: 'var(--text-primary)',
                  borderColor: 'var(--border-default)',
                }}
              />
            </div>

            <div className="space-y-[6px]">
              <label
                htmlFor="login-password"
                className="block text-[13px] font-medium"
                style={{ color: 'var(--text-label)' }}
              >
                {t('login.passwordLabel')}
              </label>
              <div className="relative">
                <input
                  id="login-password"
                  type={showPassword ? 'text' : 'password'}
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  required
                  autoComplete="current-password"
                  placeholder={t('login.passwordPlaceholder')}
                  className="w-full h-10 pl-3 pr-10 rounded-[var(--radius-md)] text-sm outline-none transition-colors border focus:border-[var(--accent-primary)] focus:ring-2 focus:ring-[var(--accent-primary)]/20"
                  style={{
                    background: 'var(--bg-input)',
                    color: 'var(--text-primary)',
                    borderColor: 'var(--border-default)',
                  }}
                />
                <button
                  type="button"
                  onClick={() => setShowPassword((v) => !v)}
                  className="icon-btn p-1 absolute right-2 top-1/2 -translate-y-1/2"
                  tabIndex={-1}
                  aria-label={showPassword ? t('login.hidePassword') : t('login.showPassword')}
                >
                  {showPassword ? <EyeOff size={15} /> : <Eye size={15} />}
                </button>
              </div>
            </div>

            <button
              type="submit"
              disabled={loading}
              className="w-full h-10 px-4 rounded-[var(--radius-md)] text-sm font-medium flex items-center justify-center cursor-pointer transition-colors disabled:opacity-50"
              style={{
                background: 'var(--accent-primary)',
                color: 'var(--accent-on-primary)',
              }}
            >
              {loading ? t('login.submitting') : t('login.submit')}
            </button>
          </form>
        </main>

        <footer className="text-xs font-medium text-center lg:text-left" style={{ color: 'var(--text-muted)' }}>
          {t('login.footer')}
        </footer>
      </section>
    </div>
  );
}
