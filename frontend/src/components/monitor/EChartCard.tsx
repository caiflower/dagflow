import { useEffect, useRef } from 'react';
import * as echarts from 'echarts';
import type { TimeSeries } from '../../api/monitor';
import { useTheme } from '../themeContext';
import { useI18n } from '../../i18n';

interface EChartCardProps {
  title: string;
  subtitle?: string;
  series?: TimeSeries[];
  timeRange?: [number, number];
  unit?: 's' | '%' | '/s' | '';
  area?: boolean;
  stacked?: boolean;
  height?: number;
  loading?: boolean;
  syncGroup?: string;
}

const LIGHT_PALETTE = [
  '#1652f0',
  '#0d7a5f',
  '#087ea4',
  '#b85d00',
  '#d93829',
  '#5b46d9',
];

const DARK_PALETTE = [
  '#4f8bff',
  '#2dd4a4',
  '#38bdf8',
  '#f59e0b',
  '#f05243',
  '#9b8aff',
];

function hexToRgba(hex: string, alpha: number): string {
  const clean = hex.replace('#', '');
  const r = parseInt(clean.slice(0, 2), 16);
  const g = parseInt(clean.slice(2, 4), 16);
  const b = parseInt(clean.slice(4, 6), 16);
  return `rgba(${r}, ${g}, ${b}, ${alpha})`;
}

function formatValue(val: number, unit: string): string {
  if (!Number.isFinite(val)) return '-';
  if (unit === 's') {
    if (val > 0 && val < 1) return `${(val * 1000).toFixed(0)}ms`;
    return `${val.toFixed(2)}s`;
  }
  if (unit === '%') return `${val.toFixed(1)}%`;
  if (unit === '/s') return `${val.toFixed(2)}/s`;
  if (Number.isInteger(val)) return String(val);
  return val.toFixed(2);
}

export default function EChartCard({
  title,
  subtitle,
  series = [],
  timeRange,
  unit = '',
  area = false,
  stacked = false,
  height = 250,
  loading = false,
  syncGroup = 'dagflow-monitor',
}: EChartCardProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<echarts.ECharts | null>(null);
  const { theme } = useTheme();
  const { t } = useI18n();

  const hasData = series.some((s) => s.points && s.points.length > 0);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const chart = echarts.init(el);
    chartRef.current = chart;
    if (syncGroup) {
      chart.group = syncGroup;
      echarts.connect(syncGroup);
    }

    const ro = new ResizeObserver(() => {
      if (!chart.isDisposed()) {
        chart.resize();
      }
    });
    ro.observe(el);

    return () => {
      ro.disconnect();
      chart.dispose();
      chartRef.current = null;
    };
  }, [syncGroup]);

  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;

    const isDark = theme === 'dark';
    const palette = isDark ? DARK_PALETTE : LIGHT_PALETTE;
    const textColor = isDark ? '#98a4b4' : '#4e5651';
    const splitLineColor = isDark ? '#1f2733' : '#e4e8e3';
    const axisPointerColor = isDark ? '#46566c' : '#9ca59d';
    const tooltipBg = isDark ? '#19202a' : '#ffffff';
    const tooltipBorder = isDark ? '#2d3848' : '#c7cdc6';
    const tooltipText = isDark ? '#f2f5f8' : '#121513';

    const option: echarts.EChartsOption = {
      color: palette,
      animationDuration: 320,
      animationEasing: 'cubicOut',
      grid: {
        top: 38,
        right: 16,
        bottom: 26,
        left: 54,
      },
      legend: {
        top: 0,
        right: 4,
        icon: 'roundRect',
        itemWidth: 10,
        itemHeight: 3,
        itemGap: 14,
        textStyle: { color: textColor, fontSize: 11, fontWeight: 500 },
      },
      tooltip: {
        trigger: 'axis',
        backgroundColor: tooltipBg,
        borderColor: tooltipBorder,
        borderWidth: 1,
        padding: [10, 14],
        extraCssText: 'border-radius: 10px; box-shadow: 0 10px 28px -6px rgba(0,0,0,0.25); backdrop-filter: blur(8px);',
        textStyle: { color: tooltipText, fontSize: 12, fontFamily: "'JetBrains Mono', monospace" },
        axisPointer: {
          type: 'line',
          lineStyle: { color: axisPointerColor, width: 1, type: 'dashed' },
        },
        valueFormatter: (v) => (typeof v === 'number' ? formatValue(v, unit) : String(v ?? '-')),
      },
      xAxis: {
        type: 'time',
        min: timeRange?.[0],
        max: timeRange?.[1],
        axisLine: { lineStyle: { color: splitLineColor } },
        axisTick: { show: false },
        axisLabel: { color: textColor, fontSize: 11, margin: 10, hideOverlap: true },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        axisLabel: {
          color: textColor,
          fontSize: 11,
          fontFamily: "'JetBrains Mono', monospace",
          formatter: (v: number) => formatValue(v, unit),
        },
        splitLine: { lineStyle: { color: splitLineColor, type: 'dashed' } },
      },
      series: series.map((s, idx) => {
        const baseColor = palette[idx % palette.length];
        const topAlpha = stacked ? (isDark ? 0.28 : 0.22) : isDark ? 0.18 : 0.14;
        return {
          name: s.name,
          type: 'line',
          smooth: 0.35,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 6,
          stack: stacked ? 'total' : undefined,
          areaStyle: area
            ? {
                color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
                  { offset: 0, color: hexToRgba(baseColor, topAlpha) },
                  { offset: 1, color: hexToRgba(baseColor, 0.01) },
                ]),
              }
            : undefined,
          lineStyle: { width: 2 },
          emphasis: { focus: 'series' },
          data: (s.points || []).map((pt) => [pt.ts, pt.value]),
        };
      }),
    };

    chart.setOption(option, true);
  }, [series, timeRange, theme, unit, area, stacked]);

  return (
    <div className="surface-card px-5 py-4 flex flex-col">
      <div className="flex items-start justify-between gap-3 mb-2">
        <div>
          <h3 className="text-[14px] font-semibold tracking-tight" style={{ color: 'var(--text-primary)' }}>
            {title}
          </h3>
          {subtitle && (
            <p className="text-xs mt-0.5" style={{ color: 'var(--text-muted)' }}>
              {subtitle}
            </p>
          )}
        </div>
        {loading && (
          <span
            className="text-[11px] font-medium px-2 py-0.5 rounded-full"
            style={{ background: 'var(--accent-subtle)', color: 'var(--accent-primary)' }}
          >
            {t('monitor.syncing')}
          </span>
        )}
      </div>

      <div className="relative" style={{ height }}>
        <div ref={containerRef} className="w-full h-full" />
        {!hasData && !loading && (
          <div
            className="absolute inset-0 flex items-center justify-center text-xs pointer-events-none"
            style={{ color: 'var(--text-muted)' }}
          >
            {t('common.noData')}
          </div>
        )}
      </div>
    </div>
  );
}
