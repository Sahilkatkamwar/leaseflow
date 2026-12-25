import React from 'react';

export interface TelemetryPoint {
  ts: string;
  jobsPerSecond: number;
  active: number;
  pending: number;
  stale: number;
}

interface ThroughputChartProps {
  points: TelemetryPoint[];
}

export const ThroughputChart: React.FC<ThroughputChartProps> = ({ points }) => {
  const width = 620;
  const height = 160;
  const padX = 12;
  const padY = 16;
  const usableW = width - padX * 2;
  const usableH = height - padY * 2;

  const series = points.length > 0 ? points : [{ ts: '', jobsPerSecond: 0, active: 0, pending: 0, stale: 0 }];
  const maxRate = Math.max(10, ...series.map((p) => p.jobsPerSecond));
  const maxDepth = Math.max(10, ...series.map((p) => p.pending + p.active + p.stale));

  const toX = (idx: number) =>
    series.length === 1
      ? padX + usableW
      : padX + (idx / (series.length - 1)) * usableW;

  const ratePath = series
    .map((p, idx) => {
      const x = toX(idx).toFixed(1);
      const y = (padY + usableH - (p.jobsPerSecond / maxRate) * usableH).toFixed(1);
      return `${idx === 0 ? 'M' : 'L'}${x},${y}`;
    })
    .join(' ');

  const depthPath = series
    .map((p, idx) => {
      const x = toX(idx).toFixed(1);
      const depth = p.pending + p.active + p.stale;
      const y = (padY + usableH - (depth / maxDepth) * usableH).toFixed(1);
      return `${idx === 0 ? 'M' : 'L'}${x},${y}`;
    })
    .join(' ');

  const latest = series[series.length - 1]!;

  return (
    <div className="panel chart-panel">
      <div className="panel-header">
        <div>
          <h3>Live Throughput &amp; Queue Depth</h3>
          <p className="muted">Rolling 45s telemetry streamed via Fastify SSE</p>
        </div>
        <div className="chart-legend">
          <span className="legend-item">
            <span className="dot dot-emerald" />
            Throughput: <strong>{latest.jobsPerSecond.toFixed(1)} jobs/s</strong>
          </span>
          <span className="legend-item">
            <span className="dot dot-cyan" />
            Queue Depth:{' '}
            <strong>{latest.pending + latest.active + latest.stale}</strong>
          </span>
        </div>
      </div>

      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="telemetry-svg"
        role="img"
        aria-label="Throughput and queue depth chart"
      >
        <defs>
          <linearGradient id="rateGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="#10b981" stopOpacity="0.28" />
            <stop offset="100%" stopColor="#10b981" stopOpacity="0" />
          </linearGradient>
        </defs>

        {[0.25, 0.5, 0.75].map((ratio) => {
          const y = padY + usableH * ratio;
          return (
            <line
              key={ratio}
              x1={padX}
              x2={width - padX}
              y1={y}
              y2={y}
              stroke="rgba(148, 163, 184, 0.12)"
              strokeDasharray="4 4"
            />
          );
        })}

        {series.length > 1 && (
          <path
            d={`${ratePath} L${toX(series.length - 1).toFixed(1)},${padY + usableH} L${toX(0).toFixed(1)},${padY + usableH} Z`}
            fill="url(#rateGrad)"
          />
        )}

        <path
          d={depthPath}
          fill="none"
          stroke="#38bdf8"
          strokeWidth="2"
          strokeDasharray="5 3"
        />
        <path
          d={ratePath}
          fill="none"
          stroke="#10b981"
          strokeWidth="2.5"
          strokeLinecap="round"
        />
      </svg>
    </div>
  );
};
