import type { ReactNode } from 'react';

interface PageHeaderProps {
  eyebrow?: string;
  title: string;
  badge?: ReactNode;
  description?: string;
  actions?: ReactNode;
  bottomBorder?: boolean;
}

export default function PageHeader({
  eyebrow,
  title,
  badge,
  description,
  actions,
  bottomBorder = false,
}: PageHeaderProps) {
  return (
    <div
      className={`flex flex-wrap items-end justify-between gap-4 ${bottomBorder ? 'pb-5' : 'pb-1'}`}
      style={bottomBorder ? { borderBottom: '1px solid var(--border-subtle)' } : undefined}
    >
      <div className="min-w-0">
        {eyebrow && (
          <div
            className="text-[11px] font-medium uppercase tracking-wider mb-1"
            style={{ color: 'var(--text-muted)' }}
          >
            {eyebrow}
          </div>
        )}
        <div className="flex items-center gap-2.5 flex-wrap">
          <h1
            className="text-[22px] font-semibold tracking-tight leading-snug"
            style={{ color: 'var(--text-primary)' }}
          >
            {title}
          </h1>
          {badge}
        </div>
        {description && (
          <p className="text-[13px] mt-1 leading-relaxed" style={{ color: 'var(--text-muted)' }}>
            {description}
          </p>
        )}
      </div>

      {actions && <div className="flex flex-wrap items-center gap-2 flex-shrink-0">{actions}</div>}
    </div>
  );
}
