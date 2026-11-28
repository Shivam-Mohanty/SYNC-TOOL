"use client";

import * as React from "react";
import { Settings } from "lucide-react";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { AppShell } from "@/components/layout/AppShell";
import { ApiTokenManager } from "@/components/settings/ApiTokenManager";
import { ByokManager } from "@/components/settings/ByokManager";

export default function SettingsPage() {
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const workspaces = useWorkspaceStore((s) => s.workspaces);

  const activeRole =
    workspaces.find((w) => w.id === activeWorkspaceId)?.role ?? null;

  return (
    <AppShell>
      <div className="mx-auto flex w-full max-w-4xl flex-1 flex-col gap-5 p-6">
        <div>
          <h1 className="flex items-center gap-2 text-lg font-semibold text-slate-100">
            <Settings className="h-5 w-5 text-sky-400" />
            <span>Workspace Settings &amp; Security</span>
          </h1>
          <p className="text-xs text-slate-400">
            Manage Vault KMS-encrypted provider keys (BYOK) and scoped LLM proxy
            API tokens.
          </p>
        </div>

        {activeWorkspaceId ? (
          <>
            <ByokManager
              key={`byok-${activeWorkspaceId}`}
              workspaceId={activeWorkspaceId}
              role={activeRole}
            />
            <ApiTokenManager
              key={`tokens-${activeWorkspaceId}`}
              workspaceId={activeWorkspaceId}
              role={activeRole}
            />
          </>
        ) : (
          <p className="text-xs text-slate-400">
            Select or create a workspace to manage settings.
          </p>
        )}
      </div>
    </AppShell>
  );
}
