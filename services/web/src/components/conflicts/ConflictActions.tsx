"use client";

import * as React from "react";
import { Check, ShieldAlert, X } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { ConflictItem, Role } from "@/lib/types";
import { hasRole } from "@/lib/utils";
import { Button } from "@/components/ui/button";

interface ConflictActionsProps {
  workspaceId: string;
  branchName: string;
  conflict: ConflictItem;
  role: Role | null;
  onResolved: (message: string) => Promise<void>;
}

export function ConflictActions({
  workspaceId,
  branchName,
  conflict,
  role,
  onResolved,
}: ConflictActionsProps) {
  const isAdmin = hasRole(role, "admin");
  const [submitting, setSubmitting] = React.useState<"approve" | "reject" | null>(
    null,
  );
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    setError(null);
    setSubmitting(null);
  }, [conflict.id, workspaceId, branchName]);

  const handleApprove = async () => {
    setSubmitting("approve");
    setError(null);
    try {
      const res = await api.approveConflict(
        workspaceId,
        branchName,
        conflict.id,
      );
      await onResolved(
        `Approved conflict ${conflict.id} -> committed v${res.mutation_version} (+${res.nodes_written} nodes, +${res.edges_written} edges).`,
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setError(err.message || "Conflict already resolved.");
        await onResolved("Conflict was already resolved; list refreshed.");
      } else if (err instanceof ApiError && err.status === 403) {
        setError("Forbidden: Admin role is required to approve conflicts.");
      } else {
        setError(
          err instanceof ApiError ? err.message : "Failed to approve conflict.",
        );
      }
    } finally {
      setSubmitting(null);
    }
  };

  const handleReject = async () => {
    setSubmitting("reject");
    setError(null);
    try {
      await api.rejectConflict(workspaceId, branchName, conflict.id);
      await onResolved(`Rejected conflict ${conflict.id}.`);
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setError(err.message || "Conflict already resolved.");
        await onResolved("Conflict was already resolved; list refreshed.");
      } else if (err instanceof ApiError && err.status === 403) {
        setError("Forbidden: Admin role is required to reject conflicts.");
      } else {
        setError(
          err instanceof ApiError ? err.message : "Failed to reject conflict.",
        );
      }
    } finally {
      setSubmitting(null);
    }
  };

  return (
    <div className="space-y-3 rounded-lg border border-slate-800 bg-slate-900/80 p-4">
      {!isAdmin && (
        <div
          role="note"
          className="flex items-center gap-2 rounded-md border border-amber-500/40 bg-amber-950/30 px-3 py-2 text-xs text-amber-200"
        >
          <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" />
          <span>
            Read-only access: Admin role is required to approve or reject
            conflicts (current role: {role ?? "none"}).
          </span>
        </div>
      )}

      {error && (
        <div
          role="alert"
          className="rounded-md border border-rose-500/40 bg-rose-950/40 px-3 py-2 text-xs text-rose-200"
        >
          {error}
        </div>
      )}

      <div className="flex flex-wrap gap-3">
        <Button
          variant="default"
          disabled={!isAdmin || submitting !== null}
          onClick={() => void handleApprove()}
        >
          <Check className="h-4 w-4" />
          <span>
            {submitting === "approve" ? "Approving..." : "Approve & Merge"}
          </span>
        </Button>

        <Button
          variant="destructive"
          disabled={!isAdmin || submitting !== null}
          onClick={() => void handleReject()}
        >
          <X className="h-4 w-4" />
          <span>{submitting === "reject" ? "Rejecting..." : "Reject"}</span>
        </Button>
      </div>
    </div>
  );
}
