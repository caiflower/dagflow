import type { FlowNode, FlowEdge } from '../types';

interface LayoutOptions {
  horizontalGap?: number;
  verticalGap?: number;
  offsetX?: number;
  offsetY?: number;
  nodeWidth?: number;
  nodeHeight?: number;
}

const defaultOpts: Required<LayoutOptions> = {
  horizontalGap: 72,
  verticalGap: 62,
  offsetX: 60,
  offsetY: 48,
  nodeWidth: 276,
  nodeHeight: 136,
};

function getVisualWidth(node: FlowNode, defaultWidth: number): number {
  return node.type === 'start' || node.type === 'end' ? 104 : defaultWidth;
}

function getVisualHeight(node: FlowNode, defaultHeight: number): number {
  return node.type === 'start' || node.type === 'end' ? 38 : defaultHeight;
}

// Compute symmetrical top-to-bottom layered layout centered around the widest rank.
export function autoLayout(nodes: FlowNode[], edges: FlowEdge[], opts?: LayoutOptions): FlowNode[] {
  const o = { ...defaultOpts, ...opts };
  if (nodes.length === 0) return [];

  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const adj = new Map<string, string[]>();
  const inDeg = new Map<string, number>();
  for (const n of nodes) {
    adj.set(n.id, []);
    inDeg.set(n.id, 0);
  }
  for (const e of edges) {
    adj.get(e.source)?.push(e.target);
    inDeg.set(e.target, (inDeg.get(e.target) || 0) + 1);
  }

  const levels: string[][] = [];
  const visited = new Set<string>();
  let queue = nodes.filter((n) => (inDeg.get(n.id) || 0) === 0).map((n) => n.id);

  while (queue.length > 0) {
    levels.push([...queue]);
    queue.forEach((id) => visited.add(id));
    const next: string[] = [];
    for (const id of queue) {
      for (const target of adj.get(id) || []) {
        inDeg.set(target, (inDeg.get(target) || 0) - 1);
        if ((inDeg.get(target) || 0) <= 0 && !visited.has(target) && !next.includes(target)) {
          next.push(target);
        }
      }
    }
    queue = next;
  }

  for (const n of nodes) {
    if (!visited.has(n.id)) {
      levels.push([n.id]);
    }
  }

  const levelWidths = levels.map((ids) => {
    const sumW = ids.reduce((acc, id) => {
      const n = nodeById.get(id);
      return acc + (n ? getVisualWidth(n, o.nodeWidth) : o.nodeWidth);
    }, 0);
    return sumW + Math.max(0, ids.length - 1) * o.horizontalGap;
  });
  const maxWidth = Math.max(...levelWidths, o.nodeWidth);

  const posMap = new Map<string, { x: number; y: number }>();
  let cursorY = o.offsetY;
  for (let level = 0; level < levels.length; level++) {
    const ids = levels[level];
    const rowWidth = levelWidths[level];
    let cursorX = o.offsetX + (maxWidth - rowWidth) / 2;
    let maxRowH = 0;

    for (const id of ids) {
      const n = nodeById.get(id);
      const w = n ? getVisualWidth(n, o.nodeWidth) : o.nodeWidth;
      const h = n ? getVisualHeight(n, o.nodeHeight) : o.nodeHeight;
      posMap.set(id, { x: Math.round(cursorX), y: Math.round(cursorY) });
      cursorX += w + o.horizontalGap;
      if (h > maxRowH) maxRowH = h;
    }
    cursorY += maxRowH + o.verticalGap;
  }

  return nodes.map((n) => ({
    ...n,
    position: posMap.get(n.id) || n.position || { x: o.offsetX, y: o.offsetY },
  }));
}

export function centerLayout(
  nodes: FlowNode[],
  edges: FlowEdge[],
  canvasWidth = 800,
  opts?: LayoutOptions,
): FlowNode[] {
  const laid = autoLayout(nodes, edges, opts);
  if (laid.length === 0) return [];

  let minX = Infinity;
  let maxX = -Infinity;
  for (const n of laid) {
    const w = getVisualWidth(n, opts?.nodeWidth || defaultOpts.nodeWidth);
    minX = Math.min(minX, n.position!.x);
    maxX = Math.max(maxX, n.position!.x + w);
  }
  const dagWidth = maxX - minX;
  const shiftX = Math.max(0, (canvasWidth - dagWidth) / 2 - minX);

  return laid.map((n) => ({
    ...n,
    position: { x: Math.round(n.position!.x + shiftX), y: n.position!.y },
  }));
}
