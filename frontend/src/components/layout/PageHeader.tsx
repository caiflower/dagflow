import type { ReactNode } from 'react';

interface PageHeaderProps {
  /** Retained for backwards compatibility; no longer rendered as an uppercase eyebrow. */
  eyebrow?: string;
  title: string;
  badge?: ReactNode;
  description?: string;
  actions?: ReactNode;
  bottomBorder?: boolean;
}

export default function PageHeader({
  title,
  badge,
  description,
  actions,
  bottomBorder = false,
}: PageHeaderProps) {
  return (
    <div
      className={`flex flex-wrap ${description ? 'items-end' : 'items-center'} justify-between gap-4 ${bottomBorder ? 'pb-4' : 'pb-1'}`}
      style={bottomBorder ? { borderBottom: '1px solid var(--border-subtle)' } : undefined}
    >
      <div className="min-w-0">
        <div className="flex items-center gap-2.5 flex-wrap">
          <h1
            className="text-[22px] font-semibold tracking-[-0.02em] leading-tight"
            style={{ color: 'var(--text-primary)' }}
          >
            {title}
          </h1>
          {badge}
        </div>
        {description && (
          <p
            className="text-[13px] mt-1.5 leading-relaxed max-w-[65ch]"
            style={{ color: 'var(--text-muted)' }}
          >
            {description}
          </p>
        )}
      </div>

      {actions && <div className="flex flex-wrap items-center gap-2 flex-shrink-0">{actions}</div>}
    </div>
  );
}
