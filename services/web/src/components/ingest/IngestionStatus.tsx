"use client";

import * as React from "react";
import { CheckCircle2, Clock } from "lucide-react";
import type { IngestResponse } from "@/lib/types";
import { usePresenceStore } from "@/stores/presence-store";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";

interface IngestionStatusProps {
  receipt: IngestResponse | null;
  submittedAtMs: number | null;
}

export function IngestionStatus({
  receipt,
  submittedAtMs,
}: IngestionStatusProps) {
  const lastMutationEvent = usePresenceStore((s) => s.lastMutationEvent);

  if (!receipt) return null;

  const isCompleted =
    lastMutationEvent !== null &&
    submittedAtMs !== null &&
    lastMutationEvent.timestamp_ms >= submittedAtMs &&
    (!receipt.branch_id ||
      !lastMutationEvent.branch_id ||
      lastMutationEvent.branch_id === receipt.branch_id);

  return (
    <Card data-testid="ingestion-status-card">
      <CardHeader>
        <div className="flex items-center justify-between gap-2">
          <CardTitle className="flex items-center gap-2">
            {isCompleted ? (
              <CheckCircle2 className="h-4 w-4 text-emerald-400" />
            ) : (
              <Clock className="h-4 w-4 text-sky-400" />
            )}
            <span>Ingestion Receipt</span>
          </CardTitle>
          <Badge variant={isCompleted ? "success" : "info"}>
            {isCompleted ? "Extraction Committed" : "Queued (202 Accepted)"}
          </Badge>
        </div>
      </CardHeader>
      <CardContent className="space-y-2 text-xs">
        <div className="grid gap-2 sm:grid-cols-3">
          <div className="rounded border border-slate-800 bg-slate-950/70 p-2.5">
            <div className="text-[11px] text-slate-400">Transcript ID</div>
            <div className="truncate font-mono text-slate-200">
              {receipt.transcript_id}
            </div>
          </div>
          <div className="rounded border border-slate-800 bg-slate-950/70 p-2.5">
            <div className="text-[11px] text-slate-400">Batches Enqueued</div>
            <div className="font-mono text-slate-200">{receipt.batches}</div>
          </div>
          <div className="rounded border border-slate-800 bg-slate-950/70 p-2.5">
            <div className="text-[11px] text-slate-400">Idempotency Key</div>
            <div className="truncate font-mono text-slate-200">
              {receipt.idempotency_key}
            </div>
          </div>
        </div>

        {isCompleted && lastMutationEvent && (
          <div
            role="status"
            className="rounded-md border border-emerald-500/40 bg-emerald-950/35 px-3 py-2 text-emerald-200"
          >
            Live update: Mutation committed at v
            {lastMutationEvent.mutation_version} (+
            {lastMutationEvent.nodes_written} nodes, +
            {lastMutationEvent.edges_written} edges).
          </div>
        )}
      </CardContent>
    </Card>
  );
}
