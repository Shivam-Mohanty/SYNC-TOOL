"use client";

import * as React from "react";
import { MousePointer2 } from "lucide-react";
import type { GraphNodeData } from "@/lib/types";
import { getCollaboratorColor } from "@/lib/utils";
import { useAuthStore } from "@/stores/auth-store";
import { usePresenceStore } from "@/stores/presence-store";

interface PresenceOverlayProps {
  nodes: GraphNodeData[];
}

export function PresenceOverlay({ nodes }: PresenceOverlayProps) {
  const currentUserId = useAuthStore((s) => s.user?.id);
  const collaborators = usePresenceStore((s) => s.collaborators);

  const remoteUsers = React.useMemo(
    () =>
      Object.values(collaborators).filter(
        (u) => !currentUserId || u.user_id !== currentUserId,
      ),
    [collaborators, currentUserId],
  );

  const nodeNameById = React.useMemo(() => {
    const map = new Map<string, string>();
    for (const node of nodes) {
      map.set(node.id, node.name);
    }
    return map;
  }, [nodes]);

  if (remoteUsers.length === 0) return null;

  return (
    <div
      data-testid="presence-overlay"
      aria-label="Active collaborators"
      className="pointer-events-none absolute inset-0 z-20 overflow-hidden"
    >
      {remoteUsers.map((collab) => {
        const color = getCollaboratorColor(collab.user_id);
        const focusedLabel = collab.focused_node_id
          ? nodeNameById.get(collab.focused_node_id) ?? collab.focused_node_id
          : null;
        const displayName = collab.name || collab.login;
        const badgeText = focusedLabel
          ? `${displayName} @ ${focusedLabel}`
          : collab.login;

        const safeX =
          typeof collab.x === "number" && Number.isFinite(collab.x)
            ? Math.max(0, collab.x)
            : 0;
        const safeY =
          typeof collab.y === "number" && Number.isFinite(collab.y)
            ? Math.max(0, collab.y)
            : 0;

        return (
          <div
            key={collab.user_id}
            data-testid={`presence-cursor-${collab.user_id}`}
            style={{
              transform: `translate(${safeX}px, ${safeY}px)`,
            }}
            className="absolute left-0 top-0 flex items-start gap-1 transition-transform duration-75"
          >
            <MousePointer2
              className="h-4 w-4 shrink-0 drop-shadow"
              style={{ color, fill: color }}
            />
            <span
              className="whitespace-nowrap rounded-full px-2 py-0.5 text-[11px] font-semibold text-slate-950 shadow"
              style={{ backgroundColor: color }}
            >
              {badgeText}
            </span>
          </div>
        );
      })}
    </div>
  );
}
