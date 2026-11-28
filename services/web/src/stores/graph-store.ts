import { create } from "zustand";
import { api } from "@/lib/api";
import type {
  ConflictItem,
  ContextCommit,
  GraphEdgeData,
  GraphNodeData,
  GraphSnapshotResponse,
  NodeType,
} from "@/lib/types";

export const DEFAULT_NODE_TYPE_FILTERS: Record<NodeType, boolean> = {
  Component: true,
  Decision: true,
  Constraint: true,
  Task: true,
};

export function computeNodeCounts(
  nodes: GraphNodeData[],
): Record<NodeType, number> {
  const counts: Record<NodeType, number> = {
    Component: 0,
    Decision: 0,
    Constraint: 0,
    Task: 0,
  };
  for (const node of nodes) {
    if (node.node_type in counts) {
      counts[node.node_type] += 1;
    }
  }
  return counts;
}

export function filterGraphData(
  nodes: GraphNodeData[],
  edges: GraphEdgeData[],
  nodeTypeFilters: Record<NodeType, boolean>,
  searchQuery: string,
  filterActive: boolean,
): { nodes: GraphNodeData[]; edges: GraphEdgeData[] } {
  if (!filterActive) {
    return { nodes, edges };
  }
  const needle = searchQuery.trim().toLowerCase();
  const visibleNodes = nodes.filter((node) => {
    if (!nodeTypeFilters[node.node_type]) return false;
    if (!needle) return true;
    return (
      (node.id ?? "").toLowerCase().includes(needle) ||
      (node.name ?? "").toLowerCase().includes(needle) ||
      (node.description ?? "").toLowerCase().includes(needle) ||
      (node.node_type ?? "").toLowerCase().includes(needle)
    );
  });
  const visibleIds = new Set(visibleNodes.map((n) => n.id));
  const visibleEdges = edges.filter(
    (edge) => visibleIds.has(edge.source) && visibleIds.has(edge.target),
  );
  return { nodes: visibleNodes, edges: visibleEdges };
}

interface GraphState {
  snapshot: GraphSnapshotResponse | null;
  nodes: GraphNodeData[];
  edges: GraphEdgeData[];
  commits: ContextCommit[];
  pendingConflictsCount: number;
  mutationVersion: number;
  cacheVersion: number;
  selectedNodeId: string | null;
  nodeTypeFilters: Record<NodeType, boolean>;
  searchQuery: string;
  filterActive: boolean;
  conflicts: ConflictItem[];
  loading: boolean;
  conflictsLoading: boolean;
  loadedWorkspaceId: string | null;
  loadedBranch: string | null;
  error: string | null;
  loadGraph: (workspaceId: string, branch: string) => Promise<void>;
  loadConflicts: (workspaceId: string, branch: string) => Promise<void>;
  setSelectedNodeId: (nodeId: string | null) => void;
  toggleNodeType: (nodeType: NodeType) => void;
  setSearchQuery: (query: string) => void;
  setFilterActive: (active: boolean) => void;
  resetFilters: () => void;
  bumpCacheVersion: (version: number) => void;
  reset: () => void;
}

export const useGraphStore = create<GraphState>((set, get) => ({
  snapshot: null,
  nodes: [],
  edges: [],
  commits: [],
  pendingConflictsCount: 0,
  mutationVersion: 0,
  cacheVersion: 0,
  selectedNodeId: null,
  nodeTypeFilters: { ...DEFAULT_NODE_TYPE_FILTERS },
  searchQuery: "",
  filterActive: true,
  conflicts: [],
  loading: false,
  conflictsLoading: false,
  loadedWorkspaceId: null,
  loadedBranch: null,
  error: null,

  loadGraph: async (workspaceId, branch) => {
    const isSameTarget =
      get().loadedWorkspaceId === workspaceId && get().loadedBranch === branch;
    if (!isSameTarget) {
      set({
        snapshot: null,
        nodes: [],
        edges: [],
        commits: [],
        pendingConflictsCount: 0,
        mutationVersion: 0,
        cacheVersion: 0,
        selectedNodeId: null,
        loadedWorkspaceId: workspaceId,
        loadedBranch: branch,
        loading: true,
        error: null,
      });
    } else {
      set({ loading: true, error: null });
    }
    try {
      const snapshot = await api.fetchGraph(workspaceId, branch);
      if (
        get().loadedWorkspaceId !== workspaceId ||
        get().loadedBranch !== branch
      ) {
        return;
      }
      const nextNodes = snapshot.nodes ?? [];
      const currentSelected = get().selectedNodeId;
      const keepSelected =
        currentSelected &&
        nextNodes.some((node) => node.id === currentSelected)
          ? currentSelected
          : null;

      set({
        snapshot,
        nodes: nextNodes,
        edges: snapshot.edges ?? [],
        commits: snapshot.commits ?? [],
        pendingConflictsCount: snapshot.pending_conflicts_count ?? 0,
        mutationVersion: snapshot.mutation_version ?? 0,
        cacheVersion: snapshot.cache_status?.version ?? 0,
        selectedNodeId: keepSelected,
        loading: false,
        error: null,
      });
    } catch (err) {
      if (
        get().loadedWorkspaceId !== workspaceId ||
        get().loadedBranch !== branch
      ) {
        return;
      }
      set({
        snapshot: null,
        nodes: [],
        edges: [],
        commits: [],
        pendingConflictsCount: 0,
        selectedNodeId: null,
        loading: false,
        error: err instanceof Error ? err.message : "Failed to load graph",
      });
    }
  },

  loadConflicts: async (workspaceId, branch) => {
    set({ conflictsLoading: true });
    try {
      const { conflicts } = await api.fetchConflicts(workspaceId, branch);
      set({
        conflicts: conflicts ?? [],
        pendingConflictsCount: conflicts?.length ?? 0,
        conflictsLoading: false,
      });
    } catch {
      set({ conflictsLoading: false });
    }
  },

  setSelectedNodeId: (nodeId) => {
    set({ selectedNodeId: nodeId });
  },

  toggleNodeType: (nodeType) => {
    set((state) => ({
      nodeTypeFilters: {
        ...state.nodeTypeFilters,
        [nodeType]: !state.nodeTypeFilters[nodeType],
      },
      filterActive: true,
    }));
  },

  setSearchQuery: (query) => {
    set({ searchQuery: query, filterActive: true });
  },

  setFilterActive: (active) => {
    set({ filterActive: active });
  },

  resetFilters: () => {
    set({
      nodeTypeFilters: { ...DEFAULT_NODE_TYPE_FILTERS },
      searchQuery: "",
      filterActive: true,
    });
  },

  bumpCacheVersion: (version) => {
    set((state) => ({
      cacheVersion: Math.max(state.cacheVersion, version),
    }));
  },

  reset: () => {
    set({
      snapshot: null,
      nodes: [],
      edges: [],
      commits: [],
      pendingConflictsCount: 0,
      mutationVersion: 0,
      cacheVersion: 0,
      selectedNodeId: null,
      nodeTypeFilters: { ...DEFAULT_NODE_TYPE_FILTERS },
      searchQuery: "",
      filterActive: true,
      conflicts: [],
      loading: false,
      conflictsLoading: false,
      loadedWorkspaceId: null,
      loadedBranch: null,
      error: null,
    });
  },
}));
