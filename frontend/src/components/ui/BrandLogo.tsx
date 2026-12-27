import { useId } from 'react';

interface BrandLogoProps {
  size?: number;
  className?: string;
}

// Sculpted precision app-mark: solid architectural badge with aligned geometric D-flow blades.
export default function BrandLogo({ size = 32, className }: BrandLogoProps) {
  const uid = useId();
  const accentGrad = `dagflow-accent-${uid}`;

  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="0 0 36 36"
      width={size}
      height={size}
      fill="none"
      className={className}
      aria-hidden="true"
    >
      <defs>
        <linearGradient id={accentGrad} x1="15" y1="18" x2="27" y2="27" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#60A5FA" />
          <stop offset="100%" stopColor="#2563EB" />
        </linearGradient>
      </defs>

      {/* Solid architectural badge */}
      <rect
        x="1"
        y="1"
        width="34"
        height="34"
        rx="9.5"
        fill="var(--text-primary)"
      />
      <rect
        x="1.5"
        y="1.5"
        width="33"
        height="33"
        rx="9"
        stroke="var(--text-inverse)"
        strokeOpacity="0.14"
        strokeWidth="1"
      />

      {/* Upper spine & forward wing (aligned top y=9, bottom y=27) */}
      <path
        d="M9.5 10.5C9.5 9.67 10.17 9 11 9H16.8C18.65 9 20.38 9.86 21.5 11.34L25.95 17.2C26.32 17.69 25.97 18.4 25.35 18.4H20.85C20.18 18.4 19.55 18.08 19.16 17.53L16.35 13.5H13.8V25.5C13.8 26.33 13.13 27 12.3 27H11C10.17 27 9.5 26.33 9.5 25.5V10.5Z"
        fill="var(--text-inverse)"
      />

      {/* Lower converging cobalt blade (baseline aligned to y=27 with crisp gap at y=19.6) */}
      <path
        d="M16.5 22.4H19.15L21.3 19.6H25.4C26.02 19.6 26.36 20.31 25.99 20.8L22.15 25.66C21.18 26.52 19.86 27 18.48 27H16.5C15.84 27 15.3 26.46 15.3 25.8V23.6C15.3 22.94 15.84 22.4 16.5 22.4Z"
        fill={`url(#${accentGrad})`}
      />
    </svg>
  );
}
