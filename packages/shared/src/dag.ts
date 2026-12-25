import type { DagNodeInput } from './types.js';

export class DagValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DagValidationError';
  }
}

export interface ValidatedDagPlan {
  order: string[];
  inDegree: Map<string, number>;
  depth: Map<string, number>;
  edges: Array<{ from: string; to: string }>;
  nodeMap: Map<string, DagNodeInput>;
}

/**
 * Validates DAG node keys, dependency references, and checks for cycles via
 * Kahn's topological sort algorithm. Also computes topological depth for UI layout.
 */
export function validateAndToposortDag(nodes: DagNodeInput[]): ValidatedDagPlan {
  if (!Array.isArray(nodes) || nodes.length === 0) {
    throw new DagValidationError('DAG must contain at least one node');
  }

  const nodeMap = new Map<string, DagNodeInput>();
  for (const node of nodes) {
    const key = typeof node.key === 'string' ? node.key.trim() : '';
    if (!key) {
      throw new DagValidationError('Every DAG node must have a non-empty key');
    }
    if (!node.type || typeof node.type !== 'string' || !node.type.trim()) {
      throw new DagValidationError(`DAG node '${key}' must specify a job type`);
    }
    if (nodeMap.has(key)) {
      throw new DagValidationError(`Duplicate DAG node key: '${key}'`);
    }
    nodeMap.set(key, { ...node, key });
  }

  const adj = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  const depth = new Map<string, number>();
  const edges: Array<{ from: string; to: string }> = [];

  for (const key of nodeMap.keys()) {
    adj.set(key, []);
    inDegree.set(key, 0);
    depth.set(key, 0);
  }

  for (const [key, node] of nodeMap.entries()) {
    const deps = Array.from(new Set(node.dependsOn ?? []));
    for (const rawParent of deps) {
      const parent = rawParent.trim();
      if (parent === key) {
        throw new DagValidationError(`Self-dependency detected on node '${key}'`);
      }
      if (!nodeMap.has(parent)) {
        throw new DagValidationError(
          `Node '${key}' depends on unknown node '${parent}'`,
        );
      }
      adj.get(parent)!.push(key);
      inDegree.set(key, (inDegree.get(key) ?? 0) + 1);
      edges.push({ from: parent, to: key });
    }
  }

  const workingDegree = new Map(inDegree);
  const queue: string[] = [];
  for (const [key, deg] of workingDegree.entries()) {
    if (deg === 0) {
      queue.push(key);
    }
  }

  const order: string[] = [];
  while (queue.length > 0) {
    const current = queue.shift()!;
    order.push(current);
    const currentDepth = depth.get(current) ?? 0;

    for (const child of adj.get(current) ?? []) {
      depth.set(child, Math.max(depth.get(child) ?? 0, currentDepth + 1));
      const nextDeg = (workingDegree.get(child) ?? 0) - 1;
      workingDegree.set(child, nextDeg);
      if (nextDeg === 0) {
        queue.push(child);
      }
    }
  }

  if (order.length !== nodeMap.size) {
    const cycleNodes = Array.from(workingDegree.entries())
      .filter(([, deg]) => deg > 0)
      .map(([key]) => key);
    throw new DagValidationError(
      `Cycle detected in DAG involving nodes: ${cycleNodes.join(', ')}`,
    );
  }

  return {
    order,
    inDegree,
    depth,
    edges,
    nodeMap,
  };
}
