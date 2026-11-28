import { create } from "zustand";
import { api } from "@/lib/api";
import type { Branch, Role, WorkspaceMembership } from "@/lib/types";

const WS_STORAGE_KEY = "sync_active_workspace_id";
const BRANCH_STORAGE_KEY = "sync_active_branch_by_ws";

function readStoredWorkspaceId(): string | null {
  if (typeof window === "undefined") return null;
  try {
    return window.localStorage.getItem(WS_STORAGE_KEY);
  } catch {
    return null;
  }
}

function writeStoredWorkspaceId(wsId: string): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(WS_STORAGE_KEY, wsId);
  } catch {
    // Ignore storage quota errors.
  }
}

function readStoredBranch(wsId: string): string | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = window.localStorage.getItem(BRANCH_STORAGE_KEY);
    if (!raw) return null;
    const map = JSON.parse(raw) as Record<string, string>;
    return typeof map[wsId] === "string" ? map[wsId] : null;
  } catch {
    return null;
  }
}

function writeStoredBranch(wsId: string, branchName: string): void {
  if (typeof window === "undefined") return;
  try {
    const raw = window.localStorage.getItem(BRANCH_STORAGE_KEY);
    const map: Record<string, string> = raw ? JSON.parse(raw) : {};
    map[wsId] = branchName;
    window.localStorage.setItem(BRANCH_STORAGE_KEY, JSON.stringify(map));
  } catch {
    // Ignore storage quota errors.
  }
}

interface WorkspaceState {
  workspaces: WorkspaceMembership[];
  activeWorkspaceId: string | null;
  branches: Branch[];
  activeBranchName: string;
  branchesReadyForWsId: string | null;
  loadingBranches: boolean;
  error: string | null;
  syncFromWorkspaces: (workspaces: WorkspaceMembership[]) => Promise<void>;
  selectWorkspace: (workspaceId: string) => Promise<void>;
  loadBranches: (workspaceId: string) => Promise<void>;
  selectBranch: (branchName: string) => void;
  createWorkspace: (name: string) => Promise<{
    workspace: WorkspaceMembership;
    branch: Branch;
  }>;
  createBranch: (name: string) => Promise<Branch>;
  updateBranchVersion: (branchId: string, mutationVersion: number) => void;
  getActiveWorkspace: () => WorkspaceMembership | null;
  getActiveRole: () => Role | null;
  reset: () => void;
}

export const useWorkspaceStore = create<WorkspaceState>((set, get) => ({
  workspaces: [],
  activeWorkspaceId: null,
  branches: [],
  activeBranchName: "main",
  branchesReadyForWsId: null,
  loadingBranches: false,
  error: null,

  syncFromWorkspaces: async (workspaces) => {
    const current = get().activeWorkspaceId;
    const stored = readStoredWorkspaceId();
    const resolved =
      workspaces.find((w) => w.id === current)?.id ??
      workspaces.find((w) => w.id === stored)?.id ??
      workspaces[0]?.id ??
      null;

    if (!resolved) {
      set({
        workspaces,
        activeWorkspaceId: null,
        branches: [],
        activeBranchName: "main",
        branchesReadyForWsId: null,
      });
      return;
    }

    if (current === resolved && get().branchesReadyForWsId === resolved) {
      set({ workspaces });
      return;
    }

    if (current !== resolved) {
      set({
        workspaces,
        activeWorkspaceId: resolved,
        branches: [],
        activeBranchName: readStoredBranch(resolved) ?? "main",
        branchesReadyForWsId: null,
      });
    } else {
      set({
        workspaces,
        activeWorkspaceId: resolved,
        branchesReadyForWsId: null,
      });
    }
    writeStoredWorkspaceId(resolved);
    await get().loadBranches(resolved);
  },

  selectWorkspace: async (workspaceId) => {
    writeStoredWorkspaceId(workspaceId);
    set({
      activeWorkspaceId: workspaceId,
      branches: [],
      activeBranchName: readStoredBranch(workspaceId) ?? "main",
      branchesReadyForWsId: null,
      error: null,
    });
    await get().loadBranches(workspaceId);
  },

  loadBranches: async (workspaceId) => {
    const isInitialOrSwitched = get().branchesReadyForWsId !== workspaceId;
    set({ loadingBranches: true, error: null });
    try {
      const { branches } = await api.listBranches(workspaceId);
      const storedBranch = readStoredBranch(workspaceId);
      const currentBranch = get().activeBranchName;
      const nextBranch = isInitialOrSwitched
        ? (branches.find((b) => b.name === storedBranch)?.name ??
          branches.find((b) => b.name === "main")?.name ??
          branches[0]?.name ??
          "main")
        : (branches.find((b) => b.name === currentBranch)?.name ??
          branches.find((b) => b.name === storedBranch)?.name ??
          branches.find((b) => b.name === "main")?.name ??
          branches[0]?.name ??
          "main");
      writeStoredBranch(workspaceId, nextBranch);
      set({
        branches,
        activeBranchName: nextBranch,
        branchesReadyForWsId: workspaceId,
        loadingBranches: false,
      });
    } catch (err) {
      set({
        branchesReadyForWsId: workspaceId,
        loadingBranches: false,
        error: err instanceof Error ? err.message : "Failed to load branches",
      });
    }
  },

  selectBranch: (branchName) => {
    const wsId = get().activeWorkspaceId;
    if (wsId) {
      writeStoredBranch(wsId, branchName);
    }
    set({ activeBranchName: branchName });
  },

  createWorkspace: async (name) => {
    const res = await api.createWorkspace(name);
    const membership: WorkspaceMembership = {
      id: res.workspace.id,
      name: res.workspace.name,
      role: res.workspace.role,
    };
    set((state) => ({
      workspaces: [...state.workspaces, membership],
      activeWorkspaceId: membership.id,
      branches: [res.branch],
      activeBranchName: res.branch.name,
      branchesReadyForWsId: membership.id,
      error: null,
    }));
    writeStoredWorkspaceId(membership.id);
    writeStoredBranch(membership.id, res.branch.name);
    return { workspace: membership, branch: res.branch };
  },

  createBranch: async (name) => {
    const wsId = get().activeWorkspaceId;
    if (!wsId) {
      throw new Error("No active workspace selected");
    }
    const { branch } = await api.createBranch(wsId, name);
    set((state) => ({
      branches: [...state.branches, branch],
      activeBranchName: branch.name,
      error: null,
    }));
    writeStoredBranch(wsId, branch.name);
    return branch;
  },

  updateBranchVersion: (branchId, mutationVersion) => {
    set((state) => ({
      branches: state.branches.map((b) =>
        b.id === branchId || b.name === branchId
          ? { ...b, mutation_version: mutationVersion }
          : b,
      ),
    }));
  },

  getActiveWorkspace: () => {
    const { workspaces, activeWorkspaceId } = get();
    return workspaces.find((w) => w.id === activeWorkspaceId) ?? null;
  },

  getActiveRole: () => {
    const active = get().getActiveWorkspace();
    return active?.role ?? null;
  },

  reset: () => {
    set({
      workspaces: [],
      activeWorkspaceId: null,
      branches: [],
      activeBranchName: "main",
      branchesReadyForWsId: null,
      loadingBranches: false,
      error: null,
    });
  },
}));
