"use client";

import * as React from "react";
import { KeyRound, ShieldAlert, Trash2 } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { BYOKKeyMetadata, BYOKProvider, Role } from "@/lib/types";
import { formatTimestamp, hasRole } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";

interface ByokManagerProps {
  workspaceId: string;
  role: Role | null;
}

const PROVIDERS: BYOKProvider[] = ["openai", "anthropic", "gemini"];

export function ByokManager({ workspaceId, role }: ByokManagerProps) {
  const isAdmin = hasRole(role, "admin");

  const [keys, setKeys] = React.useState<BYOKKeyMetadata[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [provider, setProvider] = React.useState<BYOKProvider>("openai");
  const [apiKeyInput, setApiKeyInput] = React.useState("");
  const [submitting, setSubmitting] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);
  const [notice, setNotice] = React.useState<string | null>(null);

  const loadKeys = React.useCallback(async () => {
    if (!isAdmin) return;
    setLoading(true);
    try {
      const res = await api.listByokKeys(workspaceId);
      setKeys(res.keys ?? []);
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to load BYOK keys.",
      );
    } finally {
      setLoading(false);
    }
  }, [workspaceId, isAdmin]);

  React.useEffect(() => {
    void loadKeys();
  }, [loadKeys]);

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!isAdmin) return;
    const rawKey = apiKeyInput.trim();
    if (!rawKey) {
      setError("API key is required.");
      return;
    }

    setSubmitting(true);
    setError(null);
    setNotice(null);
    try {
      const res = await api.upsertByokKey(workspaceId, provider, rawKey);
      setApiKeyInput("");
      setNotice(
        `Encrypted ${res.provider} key stored via Vault KMS (hash ${res.key_hash}).`,
      );
      await loadKeys();
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to store BYOK key.",
      );
    } finally {
      setSubmitting(false);
    }
  };

  const handleDelete = async (targetProvider: BYOKProvider) => {
    if (!isAdmin) return;
    setError(null);
    setNotice(null);
    try {
      await api.deleteByokKey(workspaceId, targetProvider);
      setNotice(`Removed ${targetProvider} key.`);
      await loadKeys();
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to delete BYOK key.",
      );
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-base">
          <KeyRound className="h-4 w-4 text-sky-400" />
          <span>BYOK Provider Keys (Vault KMS)</span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        {!isAdmin ? (
          <div
            role="note"
            className="flex items-center gap-2 rounded-md border border-amber-500/40 bg-amber-950/30 px-3 py-2 text-xs text-amber-200"
          >
            <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" />
            <span>
              Admin role is required to view or manage BYOK keys (current role:{" "}
              {role ?? "none"}).
            </span>
          </div>
        ) : (
          <>
            <form
              onSubmit={handleSave}
              className="grid gap-3 rounded-md border border-slate-800 bg-slate-950/70 p-3 sm:grid-cols-12 sm:items-end"
            >
              <div className="space-y-1 sm:col-span-3">
                <label
                  htmlFor="byok-provider"
                  className="block text-xs font-medium text-slate-300"
                >
                  Provider
                </label>
                <select
                  id="byok-provider"
                  value={provider}
                  onChange={(e) => setProvider(e.target.value as BYOKProvider)}
                  className="h-9 w-full rounded-md border border-slate-700 bg-slate-900 px-2.5 text-sm text-slate-100"
                >
                  {PROVIDERS.map((p) => (
                    <option key={p} value={p}>
                      {p}
                    </option>
                  ))}
                </select>
              </div>

              <div className="space-y-1 sm:col-span-6">
                <label
                  htmlFor="byok-api-key"
                  className="block text-xs font-medium text-slate-300"
                >
                  Provider API Key
                </label>
                <Input
                  id="byok-api-key"
                  type="password"
                  autoComplete="off"
                  value={apiKeyInput}
                  onChange={(e) => setApiKeyInput(e.target.value)}
                  placeholder="sk-..."
                />
              </div>

              <div className="sm:col-span-3">
                <Button
                  type="submit"
                  disabled={submitting}
                  className="w-full"
                >
                  {submitting ? "Encrypting..." : "Save / Rotate Key"}
                </Button>
              </div>
            </form>

            {error && (
              <p role="alert" className="text-xs text-rose-400">
                {error}
              </p>
            )}
            {notice && (
              <p role="status" className="text-xs text-emerald-300">
                {notice}
              </p>
            )}

            <div className="space-y-2">
              {loading && keys.length === 0 ? (
                <p className="text-xs text-slate-400">Loading keys...</p>
              ) : keys.length === 0 ? (
                <p className="text-xs text-slate-500">
                  No provider keys configured for this workspace.
                </p>
              ) : (
                keys.map((key) => (
                  <div
                    key={key.provider}
                    className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-slate-800 bg-slate-950/60 px-3 py-2.5 text-xs"
                  >
                    <div className="space-y-0.5">
                      <div className="flex items-center gap-2">
                        <Badge variant="info" className="uppercase">
                          {key.provider}
                        </Badge>
                        <span className="font-mono text-slate-300">
                          {key.key_hash}
                        </span>
                      </div>
                      <div className="text-[11px] text-slate-500">
                        Updated {formatTimestamp(key.updated_at)}
                      </div>
                    </div>
                    <Button
                      size="sm"
                      variant="ghost"
                      aria-label={`Delete ${key.provider} key`}
                      onClick={() => void handleDelete(key.provider)}
                    >
                      <Trash2 className="h-3.5 w-3.5 text-rose-400" />
                      <span>Delete</span>
                    </Button>
                  </div>
                ))
              )}
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
