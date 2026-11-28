import { create } from "zustand";
import { ApiError, api } from "@/lib/api";
import type { UserProfile, WorkspaceMembership } from "@/lib/types";

export type AuthStatus = "loading" | "authenticated" | "unauthenticated";

interface AuthState {
  status: AuthStatus;
  user: UserProfile | null;
  workspaces: WorkspaceMembership[];
  error: string | null;
  bootstrap: () => Promise<void>;
  logout: () => Promise<void>;
  markUnauthenticated: () => void;
  addWorkspaceMembership: (membership: WorkspaceMembership) => void;
  reset: () => void;
}

export const useAuthStore = create<AuthState>((set) => ({
  status: "loading",
  user: null,
  workspaces: [],
  error: null,

  bootstrap: async () => {
    set({ status: "loading", error: null });
    try {
      const data = await api.fetchMe();
      set({
        status: "authenticated",
        user: data.user,
        workspaces: data.workspaces ?? [],
        error: null,
      });
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        set({
          status: "unauthenticated",
          user: null,
          workspaces: [],
          error: null,
        });
        return;
      }
      set({
        status: "unauthenticated",
        user: null,
        workspaces: [],
        error: err instanceof Error ? err.message : "Authentication failed",
      });
    }
  },

  logout: async () => {
    try {
      await api.logout();
    } catch {
      // Clear local auth state even if cookie was already expired.
    }
    set({
      status: "unauthenticated",
      user: null,
      workspaces: [],
      error: null,
    });
  },

  markUnauthenticated: () => {
    set({
      status: "unauthenticated",
      user: null,
      workspaces: [],
      error: null,
    });
  },

  addWorkspaceMembership: (membership) => {
    set((state) => {
      const exists = state.workspaces.some((w) => w.id === membership.id);
      if (exists) return state;
      return { workspaces: [...state.workspaces, membership] };
    });
  },

  reset: () => {
    set({
      status: "loading",
      user: null,
      workspaces: [],
      error: null,
    });
  },
}));
