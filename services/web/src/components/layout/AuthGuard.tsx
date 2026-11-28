"use client";

import * as React from "react";
import { usePathname, useRouter } from "next/navigation";
import { setUnauthorizedHandler } from "@/lib/api";
import { useAuthStore } from "@/stores/auth-store";
import { useWorkspaceStore } from "@/stores/workspace-store";

interface AuthGuardProps {
  children: React.ReactNode;
}

export function AuthGuard({ children }: AuthGuardProps) {
  const router = useRouter();
  const pathname = usePathname();

  const status = useAuthStore((s) => s.status);
  const workspaces = useAuthStore((s) => s.workspaces);
  const bootstrap = useAuthStore((s) => s.bootstrap);
  const markUnauthenticated = useAuthStore((s) => s.markUnauthenticated);
  const syncFromWorkspaces = useWorkspaceStore((s) => s.syncFromWorkspaces);

  React.useEffect(() => {
    setUnauthorizedHandler(() => {
      markUnauthenticated();
      const target = pathname && pathname !== "/login" ? pathname : "/";
      router.replace(`/login?redirect=${encodeURIComponent(target)}`);
    });
    return () => {
      setUnauthorizedHandler(null);
    };
  }, [pathname, markUnauthenticated, router]);

  React.useEffect(() => {
    if (status === "loading") {
      void bootstrap();
    }
  }, [status, bootstrap]);

  React.useEffect(() => {
    if (status === "unauthenticated") {
      const target = pathname && pathname !== "/login" ? pathname : "/";
      router.replace(`/login?redirect=${encodeURIComponent(target)}`);
    }
  }, [status, pathname, router]);

  React.useEffect(() => {
    if (status === "authenticated") {
      void syncFromWorkspaces(workspaces);
    }
  }, [status, workspaces, syncFromWorkspaces]);

  if (status !== "authenticated") {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 text-sm text-slate-300">
        Verifying session...
      </div>
    );
  }

  return <>{children}</>;
}
