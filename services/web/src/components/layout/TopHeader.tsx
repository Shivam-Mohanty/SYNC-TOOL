"use client";

import * as React from "react";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import {
  GitBranch,
  LogOut,
  Network,
  Plus,
  Settings,
  ShieldAlert,
  Upload,
  Users,
} from "lucide-react";
import { hasRole } from "@/lib/utils";
import { useAuthStore } from "@/stores/auth-store";
import { useGraphStore } from "@/stores/graph-store";
import { usePresenceStore } from "@/stores/presence-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { BranchModal, WorkspaceModal } from "./WorkspaceModal";

export function TopHeader() {
  const pathname = usePathname();
  const router = useRouter();

  const user = useAuthStore((s) => s.user);
  const logout = useAuthStore((s) => s.logout);

  const workspaces = useWorkspaceStore((s) => s.workspaces);
  const activeWorkspaceId = useWorkspaceStore((s) => s.activeWorkspaceId);
  const branches = useWorkspaceStore((s) => s.branches);
  const activeBranchName = useWorkspaceStore((s) => s.activeBranchName);
  const selectWorkspace = useWorkspaceStore((s) => s.selectWorkspace);
  const selectBranch = useWorkspaceStore((s) => s.selectBranch);

  const pendingConflictsCount = useGraphStore((s) => s.pendingConflictsCount);
  const collaborators = usePresenceStore((s) => s.collaborators);

  const [wsModalOpen, setWsModalOpen] = React.useState(false);
  const [branchModalOpen, setBranchModalOpen] = React.useState(false);

  const activeWorkspace = workspaces.find((w) => w.id === activeWorkspaceId);
  const activeRole = activeWorkspace?.role ?? null;
  const canCreateBranch = hasRole(activeRole, "contributor");
  const devCount = Object.keys(collaborators).length;

  const navItems = [
    { href: "/", label: "Canvas", icon: Network },
    {
      href: "/conflicts",
      label: "Conflicts",
      icon: ShieldAlert,
      badge: pendingConflictsCount,
    },
    { href: "/ingest", label: "Ingestion", icon: Upload },
    { href: "/settings", label: "Settings", icon: Settings },
  ];

  const handleLogout = async () => {
    await logout();
    router.replace("/login");
  };

  return (
    <>
      <header className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 bg-slate-950/95 px-4 py-2.5 text-slate-100">
        <div className="flex flex-wrap items-center gap-3">
          <Link
            href="/"
            className="flex items-center gap-2 font-mono text-sm font-bold tracking-wider text-sky-400"
          >
            <Network className="h-4 w-4" />
            <span>SYNC TOOL</span>
          </Link>

          <div className="flex items-center gap-1.5">
            <label htmlFor="workspace-switcher" className="sr-only">
              Workspace
            </label>
            <select
              id="workspace-switcher"
              aria-label="Workspace"
              value={activeWorkspaceId ?? ""}
              onChange={(e) => {
                if (e.target.value) {
                  void selectWorkspace(e.target.value);
                }
              }}
              className="h-8 rounded-md border border-slate-700 bg-slate-900 px-2.5 text-xs text-slate-100 focus:outline-none focus:ring-2 focus:ring-sky-500"
            >
              {workspaces.length === 0 && (
                <option value="">No workspaces</option>
              )}
              {workspaces.map((ws) => (
                <option key={ws.id} value={ws.id}>
                  {ws.name}
                </option>
              ))}
            </select>
            <Button
              size="sm"
              variant="outline"
              aria-label="New Workspace"
              onClick={() => setWsModalOpen(true)}
            >
              <Plus className="h-3.5 w-3.5" />
              <span>Workspace</span>
            </Button>
          </div>

          <div className="flex items-center gap-1.5">
            <GitBranch className="h-3.5 w-3.5 text-slate-400" />
            <label htmlFor="branch-switcher" className="sr-only">
              Branch
            </label>
            <select
              id="branch-switcher"
              aria-label="Branch"
              value={activeBranchName}
              onChange={(e) => selectBranch(e.target.value)}
              disabled={!activeWorkspaceId}
              className="h-8 rounded-md border border-slate-700 bg-slate-900 px-2.5 text-xs text-slate-100 focus:outline-none focus:ring-2 focus:ring-sky-500 disabled:opacity-50"
            >
              {branches.length === 0 ? (
                <option value={activeBranchName}>{activeBranchName}</option>
              ) : (
                branches.map((branch) => (
                  <option key={branch.id} value={branch.name}>
                    {branch.name}
                  </option>
                ))
              )}
            </select>
            <Button
              size="sm"
              variant="outline"
              aria-label="New Branch"
              disabled={!activeWorkspaceId || !canCreateBranch}
              title={
                canCreateBranch
                  ? "Create a new branch"
                  : "Requires Contributor or Admin role"
              }
              onClick={() => setBranchModalOpen(true)}
            >
              <Plus className="h-3.5 w-3.5" />
              <span>Branch</span>
            </Button>
          </div>

          <Badge
            variant="info"
            data-testid="presence-dev-count"
            className="gap-1 font-mono"
          >
            <Users className="h-3 w-3" />
            <span>(Devs: {devCount})</span>
          </Badge>
        </div>

        <nav aria-label="Primary navigation" className="flex items-center gap-1">
          {navItems.map((item) => {
            const Icon = item.icon;
            const active = pathname === item.href;
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`inline-flex items-center gap-1.5 rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
                  active
                    ? "bg-sky-500/15 text-sky-300 border border-sky-500/40"
                    : "text-slate-300 hover:bg-slate-800 hover:text-white"
                }`}
              >
                <Icon className="h-3.5 w-3.5" />
                <span>{item.label}</span>
                {typeof item.badge === "number" && item.badge > 0 && (
                  <span className="ml-0.5 rounded-full bg-amber-500/20 px-1.5 py-0.2 text-[10px] font-semibold text-amber-300">
                    {item.badge}
                  </span>
                )}
              </Link>
            );
          })}
        </nav>

        <div className="flex items-center gap-2.5">
          {user && (
            <div className="flex items-center gap-2">
              <span className="text-xs font-medium text-slate-200">
                @{user.login}
              </span>
              {activeRole && (
                <Badge
                  variant={
                    activeRole === "admin"
                      ? "success"
                      : activeRole === "contributor"
                        ? "info"
                        : "default"
                  }
                  className="uppercase tracking-wide"
                >
                  {activeRole}
                </Badge>
              )}
            </div>
          )}
          <Button
            size="sm"
            variant="ghost"
            onClick={() => void handleLogout()}
            aria-label="Log out"
          >
            <LogOut className="h-3.5 w-3.5" />
            <span>Logout</span>
          </Button>
        </div>
      </header>

      <WorkspaceModal open={wsModalOpen} onOpenChange={setWsModalOpen} />
      <BranchModal open={branchModalOpen} onOpenChange={setBranchModalOpen} />
    </>
  );
}
