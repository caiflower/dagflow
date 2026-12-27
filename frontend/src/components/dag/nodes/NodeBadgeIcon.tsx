import { useId } from 'react';

type BadgeKind =
  | 'remoteFunc'
  | 'http'
  | 'grpc'
  | 'script'
  | 'local'
  | 'mcp'
  | 'branch'
  | 'start'
  | 'end'
  | 'default';

const BADGE_SURFACES: Record<BadgeKind, { top: string; bottom: string; glow: string }> = {
  remoteFunc: { top: '#242744', bottom: '#141628', glow: '#818CF8' },
  http:       { top: '#182844', bottom: '#0E1728', glow: '#60A5FA' },
  grpc:       { top: '#142E2E', bottom: '#0C1C1C', glow: '#2DD4BF' },
  script:     { top: '#2E2516', bottom: '#1A140C', glow: '#FBBF24' },
  local:      { top: '#2B2926', bottom: '#171614', glow: '#A8A29E' },
  mcp:        { top: '#2B1C38', bottom: '#170F20', glow: '#C084FC' },
  branch:     { top: '#302214', bottom: '#1B130B', glow: '#F59E0B' },
  start:      { top: '#142C22', bottom: '#0C1B15', glow: '#34D399' },
  end:        { top: '#321919', bottom: '#1D0F0F', glow: '#F87171' },
  default:    { top: '#24262B', bottom: '#141518', glow: '#60A5FA' },
};

function resolveBadgeKind(kind: string): BadgeKind {
  if (kind in BADGE_SURFACES) return kind as BadgeKind;
  return 'default';
}

// Bespoke sculpted 36x36 anodized squircle badges aligned with DAGFlow BrandLogo geometry.
export default function NodeBadgeIcon({
  kind,
  size = 34,
}: {
  kind: string;
  size?: number;
}) {
  const uid = useId();
  const resolved = resolveBadgeKind(kind);
  const surface = BADGE_SURFACES[resolved];
  const bgId = `nb-bg-${uid}`;
  const glowId = `nb-glow-${uid}`;
  const accentId = `nb-acc-${uid}`;
  const softId = `nb-soft-${uid}`;

  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="0 0 36 36"
      width={size}
      height={size}
      fill="none"
      aria-hidden="true"
      className="flex-shrink-0"
      style={{ filter: 'drop-shadow(0 2px 5px rgba(15, 14, 12, 0.16))' }}
    >
      <defs>
        <linearGradient id={bgId} x1="4" y1="2" x2="32" y2="34" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor={surface.top} />
          <stop offset="100%" stopColor={surface.bottom} />
        </linearGradient>
        <radialGradient id={glowId} cx="0.28" cy="0.22" r="0.72">
          <stop offset="0%" stopColor={surface.glow} stopOpacity="0.28" />
          <stop offset="100%" stopColor={surface.glow} stopOpacity="0" />
        </radialGradient>
        <linearGradient id={accentId} x1="9" y1="8" x2="27" y2="28" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FFFFFF" stopOpacity="0.98" />
          <stop offset="100%" stopColor={surface.glow} />
        </linearGradient>
        <linearGradient id={softId} x1="8" y1="10" x2="28" y2="26" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor={surface.glow} stopOpacity="0.92" />
          <stop offset="100%" stopColor={surface.glow} stopOpacity="0.45" />
        </linearGradient>
      </defs>

      {/* Sculpted anodized squircle chassis */}
      <rect x="0.5" y="0.5" width="35" height="35" rx="9.5" fill={`url(#${bgId})`} />
      <rect x="0.5" y="0.5" width="35" height="35" rx="9.5" fill={`url(#${glowId})`} />
      <rect
        x="1"
        y="1"
        width="34"
        height="34"
        rx="9"
        stroke="#FFFFFF"
        strokeOpacity="0.15"
        strokeWidth="1"
      />

      {resolved === 'remoteFunc' && (
        <g>
          <path d="M18 8.8L25.2 12.9L18 17L10.8 12.9L18 8.8Z" fill="#F4F6FF" />
          <path d="M10.8 13.7L17.4 17.5V25.6L10.8 21.8V13.7Z" fill={`url(#${softId})`} />
          <path d="M25.2 13.7L18.6 17.5V25.6L25.2 21.8V13.7Z" fill={surface.glow} />
          <path
            d="M7.6 14.4C6.6 16.5 6.6 19.5 7.6 21.6"
            stroke="#C7D2FE"
            strokeOpacity="0.7"
            strokeWidth="1.4"
            strokeLinecap="round"
          />
          <path
            d="M28.4 14.4C29.4 16.5 29.4 19.5 28.4 21.6"
            stroke="#C7D2FE"
            strokeOpacity="0.7"
            strokeWidth="1.4"
            strokeLinecap="round"
          />
        </g>
      )}

      {resolved === 'http' && (
        <g>
          <path
            d="M9.5 14.2C9.5 13.4 10.15 12.75 10.95 12.75H21.2L19.15 10.65C18.65 10.14 19.01 9.3 19.72 9.3H22.25C22.7 9.3 23.12 9.48 23.43 9.81L27.18 13.76C27.55 14.15 27.55 14.77 27.18 15.16L25.8 16.6H10.95C10.15 16.6 9.5 15.95 9.5 15.15V14.2Z"
            fill="#F8FAFC"
          />
          <path
            d="M26.5 21.8C26.5 22.6 25.85 23.25 25.05 23.25H14.8L16.85 25.35C17.35 25.86 16.99 26.7 16.28 26.7H13.75C13.3 26.7 12.88 26.52 12.57 26.19L8.82 22.24C8.45 21.85 8.45 21.23 8.82 20.84L10.2 19.4H25.05C25.85 19.4 26.5 20.05 26.5 20.85V21.8Z"
            fill={`url(#${accentId})`}
          />
        </g>
      )}

      {resolved === 'grpc' && (
        <g>
          <path d="M9.5 11.2L16.4 18L9.5 24.8H13.4L20.3 18L13.4 11.2H9.5Z" fill={`url(#${softId})`} />
          <path d="M16.6 11.2L23.5 18L16.6 24.8H20.5L27.4 18L20.5 11.2H16.6Z" fill="#ECFEFF" />
        </g>
      )}

      {resolved === 'script' && (
        <g>
          <path
            d="M14.3 11.8L8.8 17.3C8.4 17.7 8.4 18.3 8.8 18.7L14.3 24.2L16.1 22.4L11.7 18L16.1 13.6L14.3 11.8Z"
            fill="#FEFCE8"
          />
          <path
            d="M21.7 11.8L27.2 17.3C27.6 17.7 27.6 18.3 27.2 18.7L21.7 24.2L19.9 22.4L24.3 18L19.9 13.6L21.7 11.8Z"
            fill={`url(#${accentId})`}
          />
          <path d="M19.2 11.4L16.8 24.6" stroke="#FDE68A" strokeWidth="2.1" strokeLinecap="round" />
        </g>
      )}

      {resolved === 'local' && (
        <g>
          <path
            d="M10.4 12.4L16.2 18L10.4 23.6"
            stroke="#F4F3EE"
            strokeWidth="2.6"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
          <rect x="18.2" y="21.4" width="7.6" height="2.6" rx="1.3" fill="#60A5FA" />
        </g>
      )}

      {resolved === 'mcp' && (
        <g>
          <circle cx="14.2" cy="18" r="5.6" stroke="#F5F3FF" strokeWidth="2.4" />
          <circle cx="21.8" cy="18" r="5.6" stroke={`url(#${accentId})`} strokeWidth="2.4" />
          <circle cx="18" cy="18" r="2.1" fill="#E9D5FF" />
        </g>
      )}

      {resolved === 'branch' && (
        <g>
          <path
            d="M18 26.2V18.2M18 18.2L11.8 11.8M18 18.2L24.2 11.8"
            stroke="#FEF3C7"
            strokeWidth="2.3"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
          <circle cx="11.8" cy="11.8" r="2.4" fill="#FDE68A" />
          <circle cx="24.2" cy="11.8" r="2.4" fill={`url(#${accentId})`} />
          <rect
            x="15.8"
            y="16"
            width="4.4"
            height="4.4"
            rx="1.1"
            transform="rotate(45 18 18.2)"
            fill="#F59E0B"
          />
        </g>
      )}

      {resolved === 'start' && (
        <path d="M14.2 11.5L25.4 18L14.2 24.5V11.5Z" fill="#6EE7B7" />
      )}

      {resolved === 'end' && (
        <rect x="12.5" y="12.5" width="11" height="11" rx="2.5" fill="#FCA5A5" />
      )}

      {resolved === 'default' && (
        <g>
          <rect x="11" y="11" width="14" height="14" rx="3.5" fill="#F4F3EE" fillOpacity="0.92" />
          <rect x="14.5" y="14.5" width="7" height="7" rx="1.8" fill="#3B82F6" />
        </g>
      )}
    </svg>
  );
}
