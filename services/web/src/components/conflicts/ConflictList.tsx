"use client";

import * as React from "react";
import { AlertTriangle } from "lucide-react";
import type { ConflictItem } from "@/lib/types";
import { cn, formatTimestamp } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";

interface ConflictListProps {
  conflicts: ConflictItem[];
  selectedId: string | null;
  mutationVersion: number;
  onSelect: (conflictId: string) => void;
}

export function ConflictList({
  conflicts,
  selectedId,
  mutationVersion,
  onSelect,
}: ConflictListProps) {
  if (conflicts.length === 0) {
    return (
      <div className="rounded-lg border border-slate-800 bg-slate-900/60 p-6 text-center text-xs text-slate-400">
        No pending conflicts on this branch.
      </div>
    );
  }

  return (
    <div
      role="listbox"
      aria-label="Pending conflicts"
      className="space-y-2"
    >
      {conflicts.map((conflict) => {
        const behind = Math.max(0, mutationVersion - conflict.base_version);
        const isSelected = selectedId === conflict.id;
        return (
          <button
            key={conflict.id}
            type="button"
            role="option"
            aria-selected={isSelected}
            onClick={() => onSelect(conflict.id)}
            className={cn(
              "w-full rounded-lg border p-3 text-left transition-colors",
              isSelected
                ? "border-sky-500 bg-sky-500/10"
                : "border-slate-800 bg-slate-900/70 hover:border-slate-700",
            )}
          >
            <div className="mb-1.5 flex flex-wrap items-center justify-between gap-1.5">
              <Badge variant="warning">{conflict.conflict_type}</Badge>
              {behind > 0 && (
                <Badge
                  variant="danger"
                  data-testid={`stale-badge-${conflict.id}`}
                  className="gap-1"
                >
                  <AlertTriangle className="h-3 w-3" />
                  <span>{behind} versions behind</span>
                </Badge>
              )}
            </div>
            <div className="truncate font-mono text-xs text-slate-200">
              {conflict.entity_ids.join(", ") || conflict.id}
            </div>
            <div className="mt-1 flex items-center justify-between text-[11px] text-slate-400">
              <span>base v{conflict.base_version}</span>
              <span>{formatTimestamp(conflict.created_at)}</span>
            </div>
          </button>
        );
      })}
    </div>
  );
}
