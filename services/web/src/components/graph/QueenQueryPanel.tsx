"use client";

import * as React from "react";
import { Bot, Send } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { QueenResponse } from "@/lib/types";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";

export function QueenQueryPanel() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);

  const [query, setQuery] = React.useState("");
  const [synthesize, setSynthesize] = React.useState(true);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [response, setResponse] = React.useState<QueenResponse | null>(null);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = query.trim();
    if (!trimmed || !activeWorkspaceId || !activeBranchName) return;

    setLoading(true);
    setError(null);
    try {
      const result = await api.askQueen(
        activeWorkspaceId,
        activeBranchName,
        trimmed,
        synthesize,
      );
      setResponse(result);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? err.message
          : err instanceof Error
            ? err.message
            : "Queen query failed",
      );
    } finally {
      setLoading(false);
    }
  };

  return (
    <section className="rounded-md border border-slate-800 bg-slate-900/70 p-3">
      <div className="mb-2 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wide text-slate-200">
        <Bot className="h-3.5 w-3.5 text-violet-400" />
        <span>Queen Agent</span>
      </div>

      <form onSubmit={handleSubmit} className="space-y-2">
        <label htmlFor="queen-query-input" className="sr-only">
          Ask Queen
        </label>
        <div className="flex gap-1.5">
          <Input
            id="queen-query-input"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Ask about architecture or conflicts..."
            className="text-xs"
            maxLength={2000}
          />
          <Button
            type="submit"
            size="sm"
            disabled={loading || !query.trim() || !activeWorkspaceId}
            aria-label="Ask Queen"
          >
            <Send className="h-3.5 w-3.5" />
          </Button>
        </div>
        <label className="flex items-center gap-2 text-[11px] text-slate-400">
          <input
            type="checkbox"
            checked={synthesize}
            onChange={(e) => setSynthesize(e.target.checked)}
            className="h-3.5 w-3.5 rounded border-slate-600 bg-slate-900"
          />
          <span>Synthesize LLM answer</span>
        </label>
      </form>

      {error && (
        <p role="alert" className="mt-2 text-xs text-rose-400">
          {error}
        </p>
      )}

      {response && (
        <div className="mt-3 space-y-2 border-t border-slate-800 pt-2 text-xs">
          <div className="flex items-center justify-between gap-2">
            <Badge variant={response.cache_hit ? "success" : "info"}>
              {response.cache_hit ? "Cache Hit" : "Fresh Query"}
            </Badge>
            <span className="font-mono text-[10px] text-slate-400">
              v{response.mutation_version}
            </span>
          </div>
          <p className="whitespace-pre-wrap text-slate-200">
            {response.answer || response.context}
          </p>
          {(response.conflicts ?? []).length > 0 && (
            <div className="rounded border border-amber-500/30 bg-amber-950/30 p-2 text-[11px] text-amber-200">
              Related conflicts:{" "}
              {(response.conflicts ?? []).map((c) => c.conflict_type).join(", ")}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
