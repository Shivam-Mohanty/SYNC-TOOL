import type { GraphEdgeData, GraphNodeData, NodeType } from "@/lib/types";

const NODE_TYPE_ORDER: Record<NodeType, number> = {
  Decision: 0,
  Constraint: 1,
  Component: 2,
  Task: 3,
};

export interface PositionedNode {
  x: number;
  y: number;
}

export function layoutGraphNodes(
  nodes: GraphNodeData[],
  edges: GraphEdgeData[],
): Record<string, PositionedNode> {
  if (nodes.length === 0) return {};

  const nodeMap = new Map<string, GraphNodeData>();
  const inDegree = new Map<string, number>();
  const outgoing = new Map<string, string[]>();

  for (const node of nodes) {
    nodeMap.set(node.id, node);
    inDegree.set(node.id, 0);
    outgoing.set(node.id, []);
  }

  for (const edge of edges) {
    if (!nodeMap.has(edge.source) || !nodeMap.has(edge.target)) continue;
    if (edge.source === edge.target) continue;
    outgoing.get(edge.source)!.push(edge.target);
    inDegree.set(edge.target, (inDegree.get(edge.target) ?? 0) + 1);
  }

  const sortByDeterministicOrder = (aId: string, bId: string): number => {
    const a = nodeMap.get(aId)!;
    const b = nodeMap.get(bId)!;
    const typeDiff =
      (NODE_TYPE_ORDER[a.node_type] ?? 9) - (NODE_TYPE_ORDER[b.node_type] ?? 9);
    if (typeDiff !== 0) return typeDiff;
    return a.id.localeCompare(b.id);
  };

  const layerById = new Map<string, number>();
  const remaining = new Set(nodes.map((n) => n.id));
  let queue = Array.from(remaining)
    .filter((id) => (inDegree.get(id) ?? 0) === 0)
    .sort(sortByDeterministicOrder);

  while (remaining.size > 0) {
    if (queue.length === 0) {
      // Cycle break: pick the lowest in-degree node deterministically.
      const fallback = Array.from(remaining).sort((a, b) => {
        const degDiff = (inDegree.get(a) ?? 0) - (inDegree.get(b) ?? 0);
        return degDiff !== 0 ? degDiff : sortByDeterministicOrder(a, b);
      })[0];
      queue = [fallback];
    }

    const current = queue.shift()!;
    if (!remaining.has(current)) continue;
    remaining.delete(current);

    const currentLayer = layerById.get(current) ?? 0;
    layerById.set(current, currentLayer);

    for (const nextId of outgoing.get(current) ?? []) {
      if (!remaining.has(nextId)) continue;
      const prevLayer = layerById.get(nextId) ?? 0;
      layerById.set(nextId, Math.max(prevLayer, currentLayer + 1));
      const nextDeg = (inDegree.get(nextId) ?? 1) - 1;
      inDegree.set(nextId, nextDeg);
      if (nextDeg <= 0) {
        queue.push(nextId);
        queue.sort(sortByDeterministicOrder);
      }
    }
  }

  const layers = new Map<number, string[]>();
  for (const node of nodes) {
    const layer = layerById.get(node.id) ?? 0;
    const bucket = layers.get(layer) ?? [];
    bucket.push(node.id);
    layers.set(layer, bucket);
  }

  const positions: Record<string, PositionedNode> = {};
  const sortedLayerKeys = Array.from(layers.keys()).sort((a, b) => a - b);

  for (const layerIdx of sortedLayerKeys) {
    const ids = layers.get(layerIdx)!.sort(sortByDeterministicOrder);
    ids.forEach((id, rowIdx) => {
      positions[id] = {
        x: 60 + layerIdx * 310,
        y: 60 + rowIdx * 165,
      };
    });
  }

  return positions;
}
