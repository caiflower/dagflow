import { useId } from 'react';

interface BrandLogoProps {
  size?: number;
  className?: string;
}

export default function BrandLogo({ size = 24, className }: BrandLogoProps) {
  const uid = useId();
  const topId = `dagflow-logo-top-${uid}`;
  const bottomId = `dagflow-logo-bottom-${uid}`;

  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="8 5 52 52"
      width={size}
      height={size}
      fill="none"
      className={className}
      aria-hidden="true"
    >
      <defs>
        <linearGradient id={topId} x1="12" y1="36" x2="54" y2="14" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#4F46E5" />
          <stop offset="50%" stopColor="#0EA5E9" />
          <stop offset="100%" stopColor="#06B6D4" />
        </linearGradient>
        <linearGradient id={bottomId} x1="12" y1="28" x2="54" y2="50" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#6366F1" />
          <stop offset="100%" stopColor="#EC4899" />
        </linearGradient>
      </defs>

      <path
        d="M12 32 C24 32 32 39 50 50 C43 38 35 31 24 29 C18 28 14 30 12 32 Z"
        fill={`url(#${bottomId})`}
        fillOpacity="0.85"
      />
      <path
        d="M12 32 C24 32 34 24 52 14 C44 27 35 34 22 35 C17 35.5 14 34 12 32 Z"
        fill={`url(#${topId})`}
      />
      <path
        d="M51 10 C51 13.5 52.5 15 56 15 C52.5 15 51 16.5 51 20 C51 16.5 49.5 15 46 15 C49.5 15 51 13.5 51 10 Z"
        fill="#4F46E5"
      />
    </svg>
  );
}
