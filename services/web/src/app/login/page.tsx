"use client";

import * as React from "react";
import { useRouter, useSearchParams } from "next/navigation";
import { Github, Network, ShieldCheck } from "lucide-react";
import { getGitHubLoginUrl } from "@/lib/api";
import { useAuthStore } from "@/stores/auth-store";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";

function LoginPageContent() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const redirectParam = searchParams.get("redirect") || "/";
  const safeRedirect = redirectParam.startsWith("/") ? redirectParam : "/";
  const oauthError = searchParams.get("error");

  const status = useAuthStore((s) => s.status);
  const bootstrap = useAuthStore((s) => s.bootstrap);

  React.useEffect(() => {
    if (status === "loading") {
      void bootstrap();
    }
  }, [status, bootstrap]);

  React.useEffect(() => {
    if (status === "authenticated") {
      router.replace(safeRedirect);
    }
  }, [status, safeRedirect, router]);

  const loginUrl = getGitHubLoginUrl(safeRedirect);

  return (
    <div className="flex min-h-screen items-center justify-center bg-slate-950 px-4">
      <Card className="w-full max-w-md border-slate-800 bg-slate-900">
        <CardHeader>
          <div className="mb-2 flex items-center gap-2 font-mono text-sm font-bold text-sky-400">
            <Network className="h-5 w-5" />
            <span>SYNC TOOL</span>
          </div>
          <CardTitle className="text-lg">
            Sign in to Knowledge Workspace
          </CardTitle>
          <p className="text-xs text-slate-400">
            Authenticate with GitHub OAuth2 to access your workspace knowledge
            graphs, live presence, and conflict resolution tools.
          </p>
        </CardHeader>
        <CardContent className="space-y-4">
          {oauthError && (
            <div
              role="alert"
              className="rounded-md border border-rose-500/40 bg-rose-950/50 px-3 py-2 text-xs text-rose-200"
            >
              Authentication error: {oauthError}
            </div>
          )}

          <Button asChild size="lg" className="w-full">
            <a href={loginUrl}>
              <Github className="h-4 w-4" />
              <span>Continue with GitHub</span>
            </a>
          </Button>

          <div className="flex items-center gap-2 rounded-md border border-slate-800 bg-slate-950/70 px-3 py-2 text-[11px] text-slate-400">
            <ShieldCheck className="h-4 w-4 shrink-0 text-emerald-400" />
            <span>
              Secured by Ed25519 session cookies &amp; intra-workspace RBAC.
            </span>
          </div>
        </CardContent>
      </Card>
    </div>
  );
}

export default function LoginPage() {
  return (
    <React.Suspense
      fallback={
        <div className="flex min-h-screen items-center justify-center bg-slate-950 text-sm text-slate-400">
          Loading login...
        </div>
      }
    >
      <LoginPageContent />
    </React.Suspense>
  );
}
