import React, { useMemo, useState } from 'react';
import { GitBranch, Play, AlertTriangle } from 'lucide-react';
import type { DagBundle, JobRecord } from '../types';
import { api } from '../api';

interface DagVisualizerProps {
  dags: DagBundle[];
  onRefresh: () => void;
  onSelectJob: (jobId: string) => void;
}

export const DagVisualizer: React.FC<DagVisualizerProps> = ({
  dags,
  onRefresh,
  onSelectJob,
}) => {
  const [selectedDagId, setSelectedDagId] = useState<string | null>(null);
  const [cycleError, setCycleError] = useState<string | null>(null);

  const activeBundle = useMemo(() => {
    if (dags.length === 0) {
      return null;
    }
    return dags.find((d) => d.dag.id === selectedDagId) ?? dags[0]!;
  }, [dags, selectedDagId]);

  const layout = useMemo(() => {
    if (!activeBundle) {
      return null;
    }

    const nodeById = new Map<string, JobRecord>(
      activeBundle.nodes.map((n) => [n.id, n]),
    );
    const parents = new Map<string, string[]>();
    const children = new Map<string, string[]>();

    for (const node of activeBundle.nodes) {
      parents.set(node.id, []);
      children.set(node.id, []);
    }
    for (const edge of activeBundle.edges) {
      parents.get(edge.childJobId)?.push(edge.parentJobId);
      children.get(edge.parentJobId)?.push(edge.childJobId);
    }

    const layerOf = new Map<string, number>();
    const visited = new Set<string>();
    const getLayer = (id: string): number => {
      if (layerOf.has(id)) {
        return layerOf.get(id)!;
      }
      if (visited.has(id)) {
        return 0;
      }
      visited.add(id);
      const pIds = parents.get(id) ?? [];
      const layer =
        pIds.length === 0 ? 0 : Math.max(...pIds.map((pid) => getLayer(pid))) + 1;
      layerOf.set(id, layer);
      return layer;
    };

    for (const node of activeBundle.nodes) {
      getLayer(node.id);
    }

    const columns = new Map<number, JobRecord[]>();
    for (const node of activeBundle.nodes) {
      const col = layerOf.get(node.id) ?? 0;
      const list = columns.get(col) ?? [];
      list.push(node);
      columns.set(col, list);
    }

    const maxCols = Math.max(1, ...Array.from(columns.keys()).map((k) => k + 1));
    const maxRows = Math.max(
      1,
      ...Array.from(columns.values()).map((list) => list.length),
    );

    const nodeW = 166;
    const nodeH = 62;
    const gapX = 56;
    const gapY = 24;
    const pad = 20;

    const positions = new Map<string, { x: number; y: number }>();
    for (const [colIdx, list] of columns.entries()) {
      const colHeight = list.length * nodeH + (list.length - 1) * gapY;
      const totalH = maxRows * nodeH + (maxRows - 1) * gapY;
      const offsetY = pad + (totalH - colHeight) / 2;

      list.forEach((node, rowIdx) => {
        positions.set(node.id, {
          x: pad + colIdx * (nodeW + gapX),
          y: offsetY + rowIdx * (nodeH + gapY),
        });
      });
    }

    const svgW = pad * 2 + maxCols * nodeW + Math.max(0, maxCols - 1) * gapX;
    const svgH = pad * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * gapY;

    return { nodeById, positions, nodeW, nodeH, svgW, svgH };
  }, [activeBundle]);

  const handleTestCycleRejection = async () => {
    setCycleError(null);
    try {
      await api.submitCustomDag('Invalid Cycle Test', [
        { key: 'step_a', type: 'noop', dependsOn: ['step_b'] },
        { key: 'step_b', type: 'noop', dependsOn: ['step_a'] },
      ]);
    } catch (err) {
      setCycleError(err instanceof Error ? err.message : 'Cycle rejected');
    }
  };

  return (
    <div className="panel">
      <div className="panel-header">
        <div>
          <h3>
            <GitBranch size={16} className="inline-icon" /> DAG Workflow Engine
          </h3>
          <p className="muted">
            Topological cycle check on submit; PostgreSQL decrements{' '}
            <code>pending_deps</code> atomically on parent completion
          </p>
        </div>
        <div className="row-actions">
          <button
            className="btn btn-secondary btn-sm"
            onClick={() => void handleTestCycleRejection()}
            type="button"
          >
            <AlertTriangle size={14} /> Test Cycle Detection
          </button>
          <button
            className="btn btn-primary btn-sm"
            onClick={async () => {
              setCycleError(null);
              await api.fireSampleDag();
              onRefresh();
            }}
            type="button"
          >
            <Play size={14} /> Run Order DAG
          </button>
        </div>
      </div>

      {cycleError && (
        <div className="alert-banner alert-warning">
          <strong>400 VALIDATION_ERROR (Kahn&apos;s Topological Sort):</strong>{' '}
          {cycleError}
        </div>
      )}

      {dags.length > 0 && (
        <div className="dag-selector">
          {dags.map((bundle) => (
            <button
              key={bundle.dag.id}
              type="button"
              onClick={() => setSelectedDagId(bundle.dag.id)}
              className={`dag-pill ${
                activeBundle?.dag.id === bundle.dag.id ? 'dag-pill-active' : ''
              }`}
            >
              <span>{bundle.dag.name}</span>
              <span className={`badge badge-${bundle.dag.status}`}>
                {bundle.dag.completedNodes}/{bundle.dag.totalNodes}
              </span>
            </button>
          ))}
        </div>
      )}

      {activeBundle && layout ? (
        <div className="dag-canvas-wrap">
          <svg
            viewBox={`0 0 ${layout.svgW} ${layout.svgH}`}
            className="dag-svg"
          >
            <defs>
              <marker
                id="arrowHead"
                markerWidth="8"
                markerHeight="8"
                refX="7"
                refY="3"
                orient="auto"
              >
                <path d="M0,0 L0,6 L7,3 z" fill="#64748b" />
              </marker>
            </defs>

            {activeBundle.edges.map((edge) => {
              const from = layout.positions.get(edge.parentJobId);
              const to = layout.positions.get(edge.childJobId);
              if (!from || !to) {
                return null;
              }
              const x1 = from.x + layout.nodeW;
              const y1 = from.y + layout.nodeH / 2;
              const x2 = to.x - 4;
              const y2 = to.y + layout.nodeH / 2;
              const cx = (x1 + x2) / 2;
              return (
                <path
                  key={`${edge.parentJobId}-${edge.childJobId}`}
                  d={`M${x1},${y1} C${cx},${y1} ${cx},${y2} ${x2},${y2}`}
                  fill="none"
                  stroke="#475569"
                  strokeWidth="2"
                  markerEnd="url(#arrowHead)"
                />
              );
            })}

            {activeBundle.nodes.map((node) => {
              const pos = layout.positions.get(node.id);
              if (!pos) {
                return null;
              }
              return (
                <g
                  key={node.id}
                  transform={`translate(${pos.x}, ${pos.y})`}
                  className="dag-node-group"
                  onClick={() => onSelectJob(node.id)}
                >
                  <rect
                    width={layout.nodeW}
                    height={layout.nodeH}
                    rx="10"
                    className={`dag-node-rect state-fill-${node.state}`}
                  />
                  <text x="12" y="23" className="dag-node-title">
                    {node.dagNodeKey ?? node.type}
                  </text>
                  <text x="12" y="41" className="dag-node-meta">
                    {node.state.toUpperCase()}
                    {node.lockedBy ? ` • ${node.lockedBy}` : ''}
                    {node.pendingDeps > 0 ? ` • deps:${node.pendingDeps}` : ''}
                  </text>
                </g>
              );
            })}
          </svg>
        </div>
      ) : (
        <div className="empty-state">
          No DAG workflows yet — click <strong>Run Order DAG</strong> to spawn a
          6-node diamond dependency pipeline.
        </div>
      )}
    </div>
  );
};
