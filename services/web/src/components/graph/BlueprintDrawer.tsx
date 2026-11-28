"use client";

import * as React from "react";
import { Check, Copy, Download, FileText } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { BlueprintResponse } from "@/lib/types";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

export function BlueprintDrawer() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);

  const [open, setOpen] = React.useState(false);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [blueprint, setBlueprint] = React.useState<BlueprintResponse | null>(
    null,
  );
  const [copied, setCopied] = React.useState(false);

  const handleOpen = async () => {
    setOpen(true);
    if (!activeWorkspaceId || !activeBranchName) return;
    setLoading(true);
    setError(null);
    setCopied(false);
    try {
      const data = await api.fetchBlueprint(
        activeWorkspaceId,
        activeBranchName,
      );
      setBlueprint(data);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? err.message
          : err instanceof Error
            ? err.message
            : "Failed to export blueprint",
      );
    } finally {
      setLoading(false);
    }
  };

  const handleCopy = async () => {
    if (!blueprint?.markdown) return;
    try {
      await navigator.clipboard.writeText(blueprint.markdown);
      setCopied(true);
    } catch {
      setCopied(false);
    }
  };

  const handleDownload = () => {
    if (!blueprint?.markdown) return;
    const blob = new Blob([blueprint.markdown], {
      type: "text/markdown;charset=utf-8",
    });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = `${blueprint.branch_name.replace(/[^a-zA-Z0-9._-]/g, "_")}-blueprint.md`;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
  };

  return (
    <>
      <Button
        size="sm"
        variant="outline"
        onClick={() => void handleOpen()}
        disabled={!activeWorkspaceId}
        className="w-full justify-center"
      >
        <FileText className="h-3.5 w-3.5" />
        <span>Export Blueprint</span>
      </Button>

      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>Branch Context Blueprint</DialogTitle>
            <DialogDescription>
              Markdown snapshot exported from the knowledge graph for{" "}
              <code className="text-sky-300">{activeBranchName}</code>.
            </DialogDescription>
          </DialogHeader>

          {loading && (
            <p className="py-6 text-center text-xs text-slate-400">
              Generating blueprint...
            </p>
          )}

          {error && (
            <p role="alert" className="text-xs text-rose-400">
              {error}
            </p>
          )}

          {blueprint && !loading && (
            <div className="space-y-3">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2">
                  <Badge variant="info">{blueprint.branch_name}</Badge>
                  <span className="font-mono text-xs text-slate-400">
                    v{blueprint.mutation_version}
                  </span>
                </div>
                <div className="flex gap-2">
                  <Button
                    size="sm"
                    variant="secondary"
                    onClick={() => void handleCopy()}
                  >
                    {copied ? (
                      <>
                        <Check className="h-3.5 w-3.5 text-emerald-400" />
                        <span>Copied</span>
                      </>
                    ) : (
                      <>
                        <Copy className="h-3.5 w-3.5" />
                        <span>Copy Markdown</span>
                      </>
                    )}
                  </Button>
                  <Button size="sm" variant="default" onClick={handleDownload}>
                    <Download className="h-3.5 w-3.5" />
                    <span>Download .md</span>
                  </Button>
                </div>
              </div>

              <pre className="max-h-96 overflow-auto rounded-md border border-slate-800 bg-slate-950 p-3 font-mono text-xs text-slate-200 whitespace-pre-wrap">
                {blueprint.markdown}
              </pre>
            </div>
          )}
        </DialogContent>
      </Dialog>
    </>
  );
}
