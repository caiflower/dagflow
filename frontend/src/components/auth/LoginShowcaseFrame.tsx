import { useTheme } from '../themeContext';
import { useI18n } from '../../i18n';

// Expansive framed DAGFlow product showcase video synced to active theme and locale.
export default function LoginShowcaseFrame() {
  const { theme } = useTheme();
  const { locale } = useI18n();
  const isDark = theme === 'dark';
  const lang = locale === 'en' ? 'en' : 'zh';
  const variant = `${lang}-${isDark ? 'dark' : 'light'}`;

  const videoSrc = `/assets/dagflow-showcase-${variant}.mp4?v=3`;
  const posterSrc = `/assets/dagflow-showcase-${variant}-poster.jpg?v=3`;

  return (
    <div
      className="relative w-full max-w-[780px] rounded-[26px] overflow-hidden select-none"
      style={{
        aspectRatio: '15 / 13',
        maxHeight: 'min(80vh, 700px)',
        background: isDark ? '#1C1B19' : '#EFECE4',
        border: isDark
          ? '1px solid rgba(255, 255, 255, 0.12)'
          : '1px solid rgba(28, 25, 23, 0.11)',
        boxShadow: isDark
          ? '0 18px 40px -20px rgba(0, 0, 0, 0.52), inset 0 1px 0 rgba(255, 255, 255, 0.06)'
          : '0 24px 56px -22px rgba(28, 24, 18, 0.15), 0 4px 14px rgba(28, 24, 18, 0.05)',
      }}
    >
      <video
        key={videoSrc}
        src={videoSrc}
        poster={posterSrc}
        autoPlay
        loop
        muted
        playsInline
        preload="auto"
        className="w-full h-full object-cover"
      />
    </div>
  );
}
