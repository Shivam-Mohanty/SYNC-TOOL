"use client";

import * as React from "react";
import { AlertTriangle, GitCompare } from "lucide-react";
import type { ConflictItem } from "@/lib/types";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { formatConflictExistingLines } from "@/components/graph/ConflictQuickPanel";

interface ConflictDiffViewerProps {
  conflict: ConflictItem | null;
  mutationVersion: number;
}

export function ConflictDiffViewer({
  conflict,
  mutationVersion,
}: ConflictDiffViewerProps) {
  if (!conflict) {
    return (
      <Card>
        <CardContent className="py-12 text-center text-sm text-slate-400">
          Select a conflict from the list to inspect the side-by-side diff.
        </CardContent>
      </Card>
    );
  }

  const versionsBehind = Math.max(0, mutationVersion - conflict.base_version);
  const existingLines = formatConflictExistingLines(conflict);

  return (
    <Card data-testid="conflict-diff-viewer">
      <CardHeader>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <GitCompare className="h-4 w-4 text-sky-400" />
            <CardTitle>Conflict Diff: {conflict.conflict_type}</CardTitle>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Badge variant="outline" className="font-mono">
              base v{conflict.base_version} / current v{mutationVersion}
            </Badge>
            {versionsBehind > 0 && (
              <Badge variant="danger" className="gap-1">
                <AlertTriangle className="h-3 w-3" />
                <span>Stale ({versionsBehind} behind)</span>
              </Badge>
            )}
          </div>
        </div>
        <div className="flex flex-wrap gap-1.5 pt-1">
          {conflict.entity_ids.map((entityId) => (
            <Badge key={entityId} variant="info" className="font-mono">
              {entityId}
            </Badge>
          ))}
        </div>
      </CardHeader>

      <CardContent className="space-y-4">
        <div className="grid gap-4 md:grid-cols-2">
          <div
            data-testid="diff-existing-pane"
            className="rounded-lg border border-rose-500/35 bg-rose-950/25 p-3.5"
          >
            <div className="mb-2 flex items-center justify-between">
              <span className="text-xs font-bold uppercase tracking-wide text-rose-300">
                - was (Existing Graph State)
              </span>
            </div>
            <div className="space-y-1.5 text-xs text-rose-100">
              {existingLines.map((line) => (
                <p key={line} className="break-words">
                  {line}
                </p>
              ))}
            </div>
            <pre className="mt-3 overflow-auto rounded bg-slate-950/80 p-2 font-mono text-[11px] text-rose-200">
              {JSON.stringify(conflict.existing, null, 2)}
            </pre>
          </div>

          <div
            data-testid="diff-proposed-pane"
            className="rounded-lg border border-emerald-500/35 bg-emerald-950/25 p-3.5"
          >
            <div className="mb-2 flex items-center justify-between">
              <span className="text-xs font-bold uppercase tracking-wide text-emerald-300">
                + now (Proposed Mutation)
              </span>
            </div>

            <div className="space-y-2 text-xs text-emerald-100">
              {(conflict.proposed?.nodes ?? []).map((node) => (
                <div
                  key={node.id}
                  className="rounded border border-emerald-500/25 bg-emerald-950/40 p-2"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold">
                      [{node.node_type}] {node.name}
                    </span>
                    <span className="font-mono text-[10px] text-emerald-300">
                      conf {Math.round(node.confidence * 100)}%
                    </span>
                  </div>
                  <div className="font-mono text-[11px] text-emerald-300">
                    {node.id}
                  </div>
                  <p className="mt-1 text-emerald-100">{node.summary}</p>
                </div>
              ))}

              {(conflict.proposed?.edges ?? []).map((edge, idx) => (
                <div
                  key={`${edge.source_id}-${edge.edge_type}-${edge.target_id}-${idx}`}
                  className="rounded border border-emerald-500/25 bg-emerald-950/40 px-2 py-1.5 font-mono text-[11px] text-emerald-200"
                >
                  {edge.source_id} --{edge.edge_type}--&gt; {edge.target_id}
                </div>
              ))}
            </div>

            <pre className="mt-3 overflow-auto rounded bg-slate-950/80 p-2 font-mono text-[11px] text-emerald-200">
              {JSON.stringify(conflict.proposed, null, 2)}
            </pre>
          </div>
        </div>
      </CardContent>
    </Card>
  );
}
