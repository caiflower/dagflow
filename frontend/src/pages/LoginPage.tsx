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
import LoginShowcaseFrame from '../components/auth/LoginShowcaseFrame';
import { authApi } from '../api/auth';
import { useTheme } from '../components/themeContext';
import { getFirstAccessibleRoute, useAuthStore } from '../store/authStore';
import { useI18n } from '../i18n';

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
  const [succeeded, setSucceeded] = useState(false);
  const [error, setError] = useState('');

  const isDark = theme === 'dark';
  const langToggleTitle = locale === 'zh' ? t('lang.switchToEn') : t('lang.switchToZh');

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError('');
    setLoading(true);
    try {
      await loginWithPassword(username.trim(), password);
      setSucceeded(true);
      const targetRoute = getFirstAccessibleRoute(useAuthStore.getState().principal);
      window.setTimeout(() => {
        navigate(targetRoute, { replace: true });
      }, 240);
    } catch (err) {
      setError(err instanceof Error ? err.message : t('login.invalidCredentials'));
      setLoading(false);
    }
  };

  const handleSSO = async () => {
    setError('');
    setSsoLoading(true);
    try {
      if (config.ssoHeaderMode) {
        await loginWithSSOHeader();
        setSucceeded(true);
        const targetRoute = getFirstAccessibleRoute(useAuthStore.getState().principal);
        window.setTimeout(() => {
          navigate(targetRoute, { replace: true });
        }, 220);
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
      className="min-h-screen w-screen flex flex-col justify-between transition-colors duration-300"
      style={{
        background: isDark ? '#141413' : '#FAF9F6',
        color: 'var(--text-primary)',
      }}
    >
      {/* Clean Top Bar */}
      <header className="w-full max-w-[1520px] mx-auto flex items-center justify-between px-7 py-6 sm:px-12 lg:px-16">
        <div className="flex items-center gap-3">
          <BrandLogo size={36} className="flex-shrink-0" />
          <span className="text-[21px] font-bold tracking-[-0.03em] leading-none">DAGFlow</span>
        </div>

        <div className="flex items-center gap-1.5">
          <button
            type="button"
            onClick={toggleLocale}
            className="icon-btn px-2.5 h-8 gap-1.5 text-xs font-medium"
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
            title={isDark ? t('theme.switchToLight') : t('theme.switchToDark')}
            aria-label={isDark ? t('theme.switchToLight') : t('theme.switchToDark')}
          >
            {isDark ? <Sun size={15} /> : <Moon size={15} />}
          </button>
        </div>
      </header>

      {/* Two-part layout: left grid-aligned login column (5 cols) + right DAGFlow showcase video (7 cols) */}
      <main className="flex-1 w-full max-w-[1520px] mx-auto px-7 sm:px-12 lg:px-16 py-6 lg:pb-10 grid grid-cols-1 lg:grid-cols-12 items-center gap-12 xl:gap-16">
        <section className="lg:col-span-5 flex flex-col items-center lg:items-start justify-center animate-optical-reveal">
          <div className="w-full max-w-[432px] space-y-7">
            <h1
              className="text-[30px] sm:text-[34px] font-semibold leading-[1.16] tracking-[-0.03em] text-center lg:text-left"
              style={{ color: 'var(--text-primary)' }}
            >
              {t('login.headline')}
            </h1>

            <div
              className="w-full rounded-[20px] p-7 sm:p-9 space-y-5"
              style={{
                background: isDark ? '#1C1B1A' : '#FFFFFF',
                border: isDark
                  ? '1px solid rgba(255, 255, 255, 0.10)'
                  : '1px solid #E5E0D7',
                boxShadow: isDark
                  ? '0 16px 38px -18px rgba(0, 0, 0, 0.55)'
                  : '0 18px 44px -18px rgba(32, 26, 18, 0.09), 0 2px 8px rgba(32, 26, 18, 0.04)',
              }}
            >
              {config.ssoEnabled && (
                <div className="space-y-4">
                  <button
                    type="button"
                    onClick={handleSSO}
                    disabled={ssoLoading || succeeded}
                    className="w-full h-11 px-4 rounded-[10px] text-sm font-medium flex items-center justify-center gap-2 cursor-pointer transition-colors hover:bg-[var(--bg-hover)] disabled:opacity-50"
                    style={{
                      background: isDark ? '#252422' : '#F6F5F1',
                      color: 'var(--text-primary)',
                      border: isDark
                        ? '1px solid rgba(255, 255, 255, 0.08)'
                        : '1px solid #E5E1D8',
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
                  className="px-3.5 py-2.5 rounded-[10px] text-xs leading-relaxed"
                  style={{
                    background: 'var(--danger-subtle)',
                    color: 'var(--danger)',
                  }}
                >
                  {error}
                </div>
              )}

              <form onSubmit={handleSubmit} className="space-y-4">
                <div className="space-y-1.5">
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
                    onChange={(e) => {
                      setUsername(e.target.value);
                      if (error) setError('');
                    }}
                    required
                    autoComplete="username"
                    placeholder="admin"
                    className="w-full h-11 px-3.5 rounded-[10px] text-[14px] outline-none transition-colors border focus:border-[var(--text-primary)]"
                    style={{
                      background: isDark ? '#151413' : '#FAF9F6',
                      color: 'var(--text-primary)',
                      borderColor: isDark ? 'rgba(255, 255, 255, 0.12)' : '#DBD6CC',
                    }}
                  />
                </div>

                <div className="space-y-1.5">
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
                      onChange={(e) => {
                        setPassword(e.target.value);
                        if (error) setError('');
                      }}
                      required
                      autoComplete="current-password"
                      placeholder={t('login.passwordPlaceholder')}
                      className="w-full h-11 pl-3.5 pr-11 rounded-[10px] text-[14px] outline-none transition-colors border focus:border-[var(--text-primary)]"
                      style={{
                        background: isDark ? '#151413' : '#FAF9F6',
                        color: 'var(--text-primary)',
                        borderColor: isDark ? 'rgba(255, 255, 255, 0.10)' : '#E5E1D8',
                      }}
                    />
                    <button
                      type="button"
                      onClick={() => setShowPassword((v) => !v)}
                      className="icon-btn p-1.5 absolute right-2 top-1/2 -translate-y-1/2"
                      tabIndex={-1}
                      aria-label={showPassword ? t('login.hidePassword') : t('login.showPassword')}
                    >
                      {showPassword ? <EyeOff size={15} /> : <Eye size={15} />}
                    </button>
                  </div>
                </div>

                <button
                  type="submit"
                  disabled={loading || succeeded}
                  className="w-full h-11 px-4 mt-2 rounded-[10px] text-[14px] font-medium flex items-center justify-center cursor-pointer transition-opacity hover:opacity-90 disabled:opacity-50"
                  style={{
                    background: isDark ? '#F4F3EE' : '#191817',
                    color: isDark ? '#141413' : '#FFFFFF',
                  }}
                >
                  {succeeded
                    ? t('login.entering')
                    : loading
                      ? t('login.submitting')
                      : t('login.submit')}
                </button>
              </form>
            </div>
          </div>
        </section>

        <section className="hidden lg:flex lg:col-span-7 items-center justify-end animate-optical-reveal">
          <LoginShowcaseFrame />
        </section>
      </main>
    </div>
  );
}
