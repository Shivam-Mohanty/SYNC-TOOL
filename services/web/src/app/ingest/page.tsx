"use client";

import * as React from "react";
import { Upload } from "lucide-react";
import type { IngestResponse } from "@/lib/types";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { IngestionForm } from "@/components/ingest/IngestionForm";
import { IngestionStatus } from "@/components/ingest/IngestionStatus";
import { AppShell } from "@/components/layout/AppShell";

export default function IngestPage() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const branches = useWorkspaceStore((s) => s.branches);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);
  const workspaces = useWorkspaceStore((s) => s.workspaces);

  const [receipt, setReceipt] = React.useState<IngestResponse | null>(null);
  const [submittedAtMs, setSubmittedAtMs] = React.useState<number | null>(null);

  React.useEffect(() => {
    setReceipt(null);
    setSubmittedAtMs(null);
  }, [activeWorkspaceId]);

  const activeRole =
    workspaces.find((w) => w.id === activeWorkspaceId)?.role ?? null;

  return (
    <AppShell>
      <div className="mx-auto flex w-full max-w-4xl flex-1 flex-col gap-5 p-6">
        <div>
          <h1 className="flex items-center gap-2 text-lg font-semibold text-slate-100">
            <Upload className="h-5 w-5 text-sky-400" />
            <span>Manual Ingestion Portal</span>
          </h1>
          <p className="text-xs text-slate-400">
            Import historical AI transcripts, RFCs, or design documents into{" "}
            <code className="text-sky-300">queue:transcripts:completed</code>.
          </p>
        </div>

        {activeWorkspaceId ? (
          <>
            <IngestionForm
              key={`ingest-form-${activeWorkspaceId}`}
              workspaceId={activeWorkspaceId}
              branches={branches}
              activeBranchName={activeBranchName}
              role={activeRole}
              onSubmitted={(nextReceipt, ts) => {
                setReceipt(nextReceipt);
                setSubmittedAtMs(ts);
              }}
            />
            <IngestionStatus
              key={`ingest-status-${activeWorkspaceId}`}
              receipt={receipt}
              submittedAtMs={submittedAtMs}
            />
          </>
        ) : (
          <p className="text-xs text-slate-400">
            Select or create a workspace to ingest documents.
          </p>
        )}
      </div>
    </AppShell>
  );
}
