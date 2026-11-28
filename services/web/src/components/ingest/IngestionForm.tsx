"use client";

import * as React from "react";
import { Plus, ShieldAlert, Trash2, Upload } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type {
  Branch,
  IngestResponse,
  IngestSourceType,
  IngestTurn,
  Role,
} from "@/lib/types";
import { hasRole } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";

interface IngestionFormProps {
  workspaceId: string;
  branches: Branch[];
  activeBranchName: string;
  role: Role | null;
  onSubmitted: (receipt: IngestResponse, submittedAtMs: number) => void;
}

export function IngestionForm({
  workspaceId,
  branches,
  activeBranchName,
  role,
  onSubmitted,
}: IngestionFormProps) {
  const canIngest = hasRole(role, "contributor");

  const [branch, setBranch] = React.useState(activeBranchName || "main");
  const [title, setTitle] = React.useState("");
  const [sourceType, setSourceType] =
    React.useState<IngestSourceType>("transcript");
  const [mode, setMode] = React.useState<"raw" | "turns">("raw");
  const [content, setContent] = React.useState("");
  const [turns, setTurns] = React.useState<IngestTurn[]>([
    { role: "user", content: "" },
  ]);
  const [submitting, setSubmitting] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (activeBranchName) {
      setBranch(activeBranchName);
    }
  }, [activeBranchName]);

  const handleTurnChange = (
    index: number,
    patch: Partial<IngestTurn>,
  ) => {
    setTurns((prev) =>
      prev.map((turn, idx) => (idx === index ? { ...turn, ...patch } : turn)),
    );
  };

  const handleAddTurn = () => {
    setTurns((prev) => [
      ...prev,
      {
        role: prev[prev.length - 1]?.role === "user" ? "assistant" : "user",
        content: "",
      },
    ]);
  };

  const handleRemoveTurn = (index: number) => {
    setTurns((prev) => prev.filter((_, idx) => idx !== index));
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!canIngest) return;

    setError(null);
    if (mode === "raw" && !content.trim()) {
      setError("Content is required for raw ingestion.");
      return;
    }

    const validTurns = turns
      .map((t) => ({ role: t.role, content: t.content.trim() }))
      .filter((t) => t.content.length > 0);

    if (mode === "turns" && validTurns.length === 0) {
      setError("Provide at least one non-empty conversation turn.");
      return;
    }

    setSubmitting(true);
    try {
      const submittedAtMs = Date.now();
      const receipt = await api.ingestContent(workspaceId, {
        branch: branch || "main",
        title: title.trim() || undefined,
        source_type: sourceType,
        ...(mode === "raw" ? { content: content.trim() } : { turns: validTurns }),
      });
      onSubmitted(receipt, submittedAtMs);
      setTitle("");
      setContent("");
      setTurns([{ role: "user", content: "" }]);
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) {
        setError("Forbidden: Contributor or Admin role is required to ingest.");
      } else {
        setError(
          err instanceof ApiError ? err.message : "Failed to submit ingestion.",
        );
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-base">
          <Upload className="h-4 w-4 text-sky-400" />
          <span>Submit Context for Extraction</span>
        </CardTitle>
      </CardHeader>
      <CardContent>
        {!canIngest && (
          <div
            role="note"
            className="mb-4 flex items-center gap-2 rounded-md border border-amber-500/40 bg-amber-950/30 px-3 py-2 text-xs text-amber-200"
          >
            <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" />
            <span>
              Contributor or Admin role is required to ingest context (current
              role: {role ?? "none"}).
            </span>
          </div>
        )}

        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="grid gap-4 sm:grid-cols-3">
            <div className="space-y-1.5">
              <label
                htmlFor="ingest-branch"
                className="block text-xs font-medium text-slate-300"
              >
                Target Branch
              </label>
              <select
                id="ingest-branch"
                value={branch}
                onChange={(e) => setBranch(e.target.value)}
                disabled={!canIngest}
                className="h-9 w-full rounded-md border border-slate-700 bg-slate-900 px-3 text-sm text-slate-100 focus:outline-none focus:ring-2 focus:ring-sky-500 disabled:opacity-50"
              >
                {branches.length === 0 ? (
                  <option value={branch}>{branch}</option>
                ) : (
                  branches.map((b) => (
                    <option key={b.id} value={b.name}>
                      {b.name}
                    </option>
                  ))
                )}
              </select>
            </div>

            <div className="space-y-1.5">
              <label
                htmlFor="ingest-source-type"
                className="block text-xs font-medium text-slate-300"
              >
                Source Type
              </label>
              <select
                id="ingest-source-type"
                value={sourceType}
                onChange={(e) =>
                  setSourceType(e.target.value as IngestSourceType)
                }
                disabled={!canIngest}
                className="h-9 w-full rounded-md border border-slate-700 bg-slate-900 px-3 text-sm text-slate-100 focus:outline-none focus:ring-2 focus:ring-sky-500 disabled:opacity-50"
              >
                <option value="transcript">Transcript</option>
                <option value="design_doc">Design Doc</option>
                <option value="rfc">RFC</option>
              </select>
            </div>

            <div className="space-y-1.5">
              <label
                htmlFor="ingest-title"
                className="block text-xs font-medium text-slate-300"
              >
                Title
              </label>
              <Input
                id="ingest-title"
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                placeholder="e.g. Auth Architecture RFC"
                disabled={!canIngest}
              />
            </div>
          </div>

          <Tabs
            value={mode}
            onValueChange={(v) => setMode(v as "raw" | "turns")}
          >
            <TabsList>
              <TabsTrigger value="raw">Raw Content</TabsTrigger>
              <TabsTrigger value="turns">Structured Turns</TabsTrigger>
            </TabsList>

            <TabsContent value="raw">
              <div className="space-y-1.5">
                <label
                  htmlFor="ingest-content"
                  className="block text-xs font-medium text-slate-300"
                >
                  Document / Transcript Content
                </label>
                <Textarea
                  id="ingest-content"
                  rows={8}
                  value={content}
                  onChange={(e) => setContent(e.target.value)}
                  placeholder="Paste architecture notes, RFC markdown, or raw AI session transcript..."
                  disabled={!canIngest}
                />
              </div>
            </TabsContent>

            <TabsContent value="turns">
              <div className="space-y-3">
                {turns.map((turn, idx) => (
                  <div
                    key={idx}
                    className="flex flex-col gap-2 rounded-md border border-slate-800 bg-slate-950/70 p-3 sm:flex-row sm:items-start"
                  >
                    <select
                      aria-label={`Turn ${idx + 1} role`}
                      value={turn.role}
                      onChange={(e) =>
                        handleTurnChange(idx, {
                          role: e.target.value as "user" | "assistant",
                        })
                      }
                      disabled={!canIngest}
                      className="h-9 rounded-md border border-slate-700 bg-slate-900 px-2.5 text-xs text-slate-100"
                    >
                      <option value="user">user</option>
                      <option value="assistant">assistant</option>
                    </select>
                    <Textarea
                      aria-label={`Turn ${idx + 1} content`}
                      rows={2}
                      value={turn.content}
                      onChange={(e) =>
                        handleTurnChange(idx, { content: e.target.value })
                      }
                      placeholder="Enter turn message..."
                      disabled={!canIngest}
                      className="min-h-[60px] flex-1"
                    />
                    {turns.length > 1 && (
                      <Button
                        type="button"
                        size="sm"
                        variant="ghost"
                        aria-label={`Remove turn ${idx + 1}`}
                        onClick={() => handleRemoveTurn(idx)}
                        disabled={!canIngest}
                      >
                        <Trash2 className="h-3.5 w-3.5 text-rose-400" />
                      </Button>
                    )}
                  </div>
                ))}
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  onClick={handleAddTurn}
                  disabled={!canIngest}
                >
                  <Plus className="h-3.5 w-3.5" />
                  <span>Add Turn</span>
                </Button>
              </div>
            </TabsContent>
          </Tabs>

          {error && (
            <div
              role="alert"
              className="rounded-md border border-rose-500/40 bg-rose-950/40 px-3 py-2 text-xs text-rose-200"
            >
              {error}
            </div>
          )}

          <div className="flex justify-end">
            <Button type="submit" disabled={!canIngest || submitting}>
              <Upload className="h-4 w-4" />
              <span>{submitting ? "Queueing..." : "Enqueue Ingestion"}</span>
            </Button>
          </div>
        </form>
      </CardContent>
    </Card>
  );
}
