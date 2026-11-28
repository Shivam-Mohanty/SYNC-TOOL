"use client";

import * as React from "react";
import { Check, Copy, Key, Plus, ShieldAlert, Trash2 } from "lucide-react";
import { ApiError, api } from "@/lib/api";
import type { APITokenRecord, Role } from "@/lib/types";
import { formatTimestamp, hasRole } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";

interface ApiTokenManagerProps {
  workspaceId: string;
  role: Role | null;
}

export function ApiTokenManager({ workspaceId, role }: ApiTokenManagerProps) {
  const isAdmin = hasRole(role, "admin");

  const [tokens, setTokens] = React.useState<APITokenRecord[]>([]);
  const [loading, setLoading] = React.useState(false);
  const [tokenName, setTokenName] = React.useState("");
  const [ttlHours, setTtlHours] = React.useState("720");
  const [minting, setMinting] = React.useState(false);
  const [mintedToken, setMintedToken] = React.useState<string | null>(null);
  const [copied, setCopied] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);

  const loadTokens = React.useCallback(async () => {
    if (!isAdmin) return;
    setLoading(true);
    try {
      const res = await api.listTokens(workspaceId);
      setTokens(res.tokens ?? []);
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to load API tokens.",
      );
    } finally {
      setLoading(false);
    }
  }, [workspaceId, isAdmin]);

  React.useEffect(() => {
    void loadTokens();
  }, [loadTokens]);

  const handleMint = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!isAdmin) return;
    const trimmed = tokenName.trim();
    if (!trimmed) {
      setError("Token name is required.");
      return;
    }

    const parsedTtl = Number.parseInt(ttlHours, 10);
    const safeTtl =
      Number.isFinite(parsedTtl) && parsedTtl > 0 ? parsedTtl : 720;

    setMinting(true);
    setError(null);
    setCopied(false);
    try {
      const res = await api.createToken(workspaceId, trimmed, safeTtl);
      setMintedToken(res.token);
      setTokenName("");
      await loadTokens();
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to mint API token.",
      );
    } finally {
      setMinting(false);
    }
  };

  const handleRevoke = async (jti: string) => {
    if (!isAdmin) return;
    setError(null);
    try {
      await api.revokeToken(workspaceId, jti);
      await loadTokens();
    } catch (err) {
      setError(
        err instanceof ApiError ? err.message : "Failed to revoke API token.",
      );
    }
  };

  const handleCopyToken = async () => {
    if (!mintedToken) return;
    try {
      await navigator.clipboard.writeText(mintedToken);
      setCopied(true);
    } catch {
      setCopied(false);
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-base">
          <Key className="h-4 w-4 text-violet-400" />
          <span>Workspace Proxy API Tokens</span>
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
              Admin role is required to manage API tokens (current role:{" "}
              {role ?? "none"}).
            </span>
          </div>
        ) : (
          <>
            <form
              onSubmit={handleMint}
              className="grid gap-3 rounded-md border border-slate-800 bg-slate-950/70 p-3 sm:grid-cols-12 sm:items-end"
            >
              <div className="space-y-1 sm:col-span-6">
                <label
                  htmlFor="token-name-input"
                  className="block text-xs font-medium text-slate-300"
                >
                  Token Name
                </label>
                <Input
                  id="token-name-input"
                  value={tokenName}
                  onChange={(e) => setTokenName(e.target.value)}
                  placeholder="e.g. cursor-ci-agent"
                  maxLength={100}
                />
              </div>

              <div className="space-y-1 sm:col-span-3">
                <label
                  htmlFor="token-ttl-input"
                  className="block text-xs font-medium text-slate-300"
                >
                  TTL (hours)
                </label>
                <Input
                  id="token-ttl-input"
                  type="number"
                  min={1}
                  max={8760}
                  value={ttlHours}
                  onChange={(e) => setTtlHours(e.target.value)}
                />
              </div>

              <div className="sm:col-span-3">
                <Button type="submit" disabled={minting} className="w-full">
                  <Plus className="h-3.5 w-3.5" />
                  <span>{minting ? "Minting..." : "Mint Token"}</span>
                </Button>
              </div>
            </form>

            {mintedToken && (
              <div
                data-testid="minted-token-banner"
                className="space-y-2 rounded-md border border-emerald-500/40 bg-emerald-950/30 p-3 text-xs"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="font-semibold text-emerald-300">
                    Token Created (shown once — copy now)
                  </span>
                  <div className="flex gap-2">
                    <Button
                      size="sm"
                      variant="secondary"
                      onClick={() => void handleCopyToken()}
                    >
                      {copied ? (
                        <>
                          <Check className="h-3.5 w-3.5 text-emerald-400" />
                          <span>Copied</span>
                        </>
                      ) : (
                        <>
                          <Copy className="h-3.5 w-3.5" />
                          <span>Copy Token</span>
                        </>
                      )}
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      onClick={() => setMintedToken(null)}
                    >
                      Dismiss
                    </Button>
                  </div>
                </div>
                <pre className="overflow-auto rounded bg-slate-950 p-2 font-mono text-[11px] text-emerald-200">
                  {mintedToken}
                </pre>
              </div>
            )}

            {error && (
              <p role="alert" className="text-xs text-rose-400">
                {error}
              </p>
            )}

            <div className="space-y-2">
              {loading && tokens.length === 0 ? (
                <p className="text-xs text-slate-400">Loading tokens...</p>
              ) : tokens.length === 0 ? (
                <p className="text-xs text-slate-500">
                  No API tokens minted yet.
                </p>
              ) : (
                tokens.map((tok) => {
                  const isRevoked = Boolean(tok.revoked_at);
                  return (
                    <div
                      key={tok.jti}
                      className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-slate-800 bg-slate-950/60 px-3 py-2.5 text-xs"
                    >
                      <div className="space-y-0.5">
                        <div className="flex items-center gap-2">
                          <span className="font-medium text-slate-200">
                            {tok.name}
                          </span>
                          <Badge variant={isRevoked ? "danger" : "success"}>
                            {isRevoked ? "Revoked" : "Active"}
                          </Badge>
                        </div>
                        <div className="font-mono text-[11px] text-slate-400">
                          {tok.jti} • Expires {formatTimestamp(tok.expires_at)}
                        </div>
                      </div>

                      {!isRevoked && (
                        <Button
                          size="sm"
                          variant="ghost"
                          aria-label={`Revoke ${tok.name}`}
                          onClick={() => void handleRevoke(tok.jti)}
                        >
                          <Trash2 className="h-3.5 w-3.5 text-rose-400" />
                          <span>Revoke</span>
                        </Button>
                      )}
                    </div>
                  );
                })
              )}
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
