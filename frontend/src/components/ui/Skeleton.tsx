interface SkeletonProps {
  className?: string;
}

export function Skeleton({ className = '' }: SkeletonProps) {
  return (
    <div
      aria-hidden="true"
      className={`animate-pulse rounded-[var(--radius-sm)] ${className}`}
      style={{ background: 'var(--bg-tertiary)' }}
    />
  );
}

export function TableSkeleton({ rows = 5 }: { rows?: number }) {
  return (
    <div className="surface-card overflow-hidden">
      <div
        className="px-5 py-3 flex items-center gap-4"
        style={{
          background: 'var(--bg-primary)',
          borderBottom: '1px solid var(--border-subtle)',
        }}
      >
        <Skeleton className="h-3.5 w-32" />
        <Skeleton className="h-3.5 w-16 ml-auto" />
        <Skeleton className="h-3.5 w-20" />
        <Skeleton className="h-3.5 w-24" />
      </div>
      <div className="divide-y" style={{ borderColor: 'var(--border-subtle)' }}>
        {Array.from({ length: rows }).map((_, i) => (
          <div key={i} className="px-5 py-4 flex items-center gap-4">
            <Skeleton className="w-8 h-8 rounded-[var(--radius-md)] flex-shrink-0" />
            <div className="flex-1 space-y-2 min-w-0">
              <Skeleton className="h-3.5 w-48 max-w-[60%]" />
              <Skeleton className="h-3 w-72 max-w-[85%]" />
            </div>
            <Skeleton className="h-5 w-12 hidden sm:block" />
            <Skeleton className="h-5 w-16 hidden sm:block" />
            <div className="hidden sm:flex items-center gap-2">
              <Skeleton className="w-7 h-7" />
              <Skeleton className="w-7 h-7" />
              <Skeleton className="w-7 h-7" />
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}
