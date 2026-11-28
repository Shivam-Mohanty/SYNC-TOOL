import { create } from "zustand";
import type {
  PresenceUser,
  RealtimeConnectionMode,
  RealtimeServerEvent,
} from "@/lib/types";

export interface MutationCommittedNotice {
  workspace_id: string;
  branch_id: string;
  mutation_version: number;
  nodes_written: number;
  edges_written: number;
  timestamp_ms: number;
}

interface PresenceState {
  connectionMode: RealtimeConnectionMode;
  collaborators: Record<string, PresenceUser>;
  lastMutationEvent: MutationCommittedNotice | null;
  lastCacheInvalidationVersion: number | null;
  setConnectionMode: (mode: RealtimeConnectionMode) => void;
  applyRealtimeEvent: (event: RealtimeServerEvent) => void;
  reset: () => void;
}

export const usePresenceStore = create<PresenceState>((set) => ({
  connectionMode: "disconnected",
  collaborators: {},
  lastMutationEvent: null,
  lastCacheInvalidationVersion: null,

  setConnectionMode: (mode) => {
    set({ connectionMode: mode });
  },

  applyRealtimeEvent: (event) => {
    switch (event.type) {
      case "PRESENCE_STATE": {
        const next: Record<string, PresenceUser> = {};
        for (const user of event.users ?? []) {
          if (user && user.user_id) {
            next[user.user_id] = user;
          }
        }
        set({ collaborators: next });
        break;
      }
      case "PRESENCE_JOIN":
      case "CURSOR_MOVE": {
        set((state) => ({
          collaborators: {
            ...state.collaborators,
            [event.user_id]: {
              user_id: event.user_id,
              login: event.login,
              name: event.name,
              avatar_url: event.avatar_url,
              x: event.x,
              y: event.y,
              focused_node_id: event.focused_node_id ?? null,
              updated_at_ms: event.updated_at_ms,
              timestamp_ms: event.timestamp_ms,
            },
          },
        }));
        break;
      }
      case "PRESENCE_LEAVE": {
        set((state) => {
          const next = { ...state.collaborators };
          delete next[event.user_id];
          return { collaborators: next };
        });
        break;
      }
      case "MUTATION_COMMITTED": {
        set({
          lastMutationEvent: {
            workspace_id: event.workspace_id,
            branch_id: event.branch_id,
            mutation_version: event.mutation_version,
            nodes_written: event.nodes_written,
            edges_written: event.edges_written,
            timestamp_ms: event.timestamp_ms,
          },
        });
        break;
      }
      case "BRANCH_CACHE_INVALIDATED": {
        set({ lastCacheInvalidationVersion: event.mutation_version });
        break;
      }
      case "PONG":
        break;
    }
  },

  reset: () => {
    set({
      connectionMode: "disconnected",
      collaborators: {},
      lastMutationEvent: null,
      lastCacheInvalidationVersion: null,
    });
  },
}));
