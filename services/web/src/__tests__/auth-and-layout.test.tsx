import * as React from "react";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AppShell } from "@/components/layout/AppShell";
import LoginPage from "@/app/login/page";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

const replaceMock = vi.fn();
let currentPathname = "/";
let currentSearchParams = new URLSearchParams();

vi.mock("next/navigation", () => ({
  useRouter: () => ({
    push: vi.fn(),
    replace: replaceMock,
  }),
  usePathname: () => currentPathname,
  useSearchParams: () => currentSearchParams,
}));

describe("Auth, Layout, Switchers & TimelineBar", () => {
  const origWebSocket = globalThis.WebSocket;
  const origEventSource = globalThis.EventSource;

  beforeEach(() => {
    replaceMock.mockReset();
    currentPathname = "/";
    currentSearchParams = new URLSearchParams();
    MockWebSocket.reset();
    MockEventSource.reset();
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
    globalThis.EventSource = MockEventSource as unknown as typeof EventSource;
  });

  afterEach(() => {
    globalThis.WebSocket = origWebSocket;
    globalThis.EventSource = origEventSource;
  });

  it("renders GitHub OAuth2 login CTA and OAuth error on /login", async () => {
    currentPathname = "/login";
    currentSearchParams = new URLSearchParams(
      "redirect=/conflicts&error=access_denied",
    );

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({ status: 401, body: { error: "unauthorized" } }),
      },
    ]);

    render(<LoginPage />);

    const link = await screen.findByRole("link", {
      name: /continue with github/i,
    });
    expect(link).toHaveAttribute(
      "href",
      "http://localhost:8080/auth/github/login?redirect=%2Fconflicts",
    );
    expect(
      screen.getByText(/authentication error: access_denied/i),
    ).toBeInTheDocument();
  });

  it("redirects unauthenticated users via AuthGuard to /login?redirect=...", async () => {
    currentPathname = "/settings";
    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({ status: 401, body: { error: "unauthorized" } }),
      },
    ]);

    render(
      <AppShell>
        <div>Protected Content</div>
      </AppShell>,
    );

    await waitFor(() => {
      expect(replaceMock).toHaveBeenCalledWith(
        "/login?redirect=%2Fsettings",
      );
    });
  });

  it("renders Workspace/Branch switchers, creates workspace & handles 409 branch error, updates (Devs: N) & TimelineBar", async () => {
    const user = userEvent.setup();
    let branches = [
      {
        id: "br-main",
        workspace_id: "ws-1",
        name: "main",
        mutation_version: 3,
        is_active: true,
      },
    ];

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-1",
              github_id: 101,
              login: "bob",
              name: "Bob",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core Platform", role: "admin" }],
          },
        }),
      },
      {
        method: "GET",
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({ body: { branches } }),
      },
      {
        method: "POST",
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: (_url, init) => {
          const body = JSON.parse(String(init?.body));
          if (body.name === "main") {
            return { status: 409, body: { error: "branch already exists" } };
          }
          const created = {
            id: "br-feat",
            workspace_id: "ws-1",
            name: body.name,
            mutation_version: 1,
            is_active: true,
          };
          branches = [...branches, created];
          return { status: 201, body: { branch: created } };
        },
      },
      {
        method: "POST",
        match: "/api/workspaces",
        handler: (_url, init) => {
          const body = JSON.parse(String(init?.body));
          return {
            status: 201,
            body: {
              workspace: {
                id: "ws-2",
                name: body.name,
                role: "admin",
                created_at: "2026-11-28T12:00:00Z",
              },
              branch: {
                id: "br-2-main",
                workspace_id: "ws-2",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
            },
          };
        },
      },
      {
        match: "/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-main",
            branch_name: "main",
            mutation_version: 3,
            nodes: [],
            edges: [],
            commits: [
              {
                id: "c-3",
                transcript_id: "t-3",
                mutation_version: 3,
                nodes_written: 4,
                edges_written: 2,
                created_at: "2026-11-28T12:05:00Z",
              },
            ],
            pending_conflicts_count: 1,
            cache_status: { version: 3 },
          },
        }),
      },
      {
        match: "/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
      },
    ]);

    render(
      <AppShell>
        <div>Shell Body</div>
      </AppShell>,
    );

    await screen.findByText("Shell Body");

    // Verify TimelineBar details
    expect(await screen.findByText("Commit #3")).toBeInTheDocument();
    expect(screen.getByText(/Version: v3/i)).toBeInTheDocument();
    expect(screen.getByText(/Cache: v3 \(Synced\)/i)).toBeInTheDocument();

    // Simulate WS open + PRESENCE_STATE
    await waitFor(() => {
      expect(MockWebSocket.instances.length).toBeGreaterThan(0);
    });
    const ws = MockWebSocket.instances[0];
    act(() => {
      ws.simulateOpen();
      ws.simulateMessage({
        type: "PRESENCE_STATE",
        users: [
          {
            user_id: "u-1",
            login: "bob",
            name: "Bob",
            avatar_url: "",
            x: 0,
            y: 0,
            focused_node_id: null,
          },
          {
            user_id: "u-2",
            login: "alice",
            name: "Alice",
            avatar_url: "",
            x: 120,
            y: 80,
            focused_node_id: null,
          },
        ],
      });
    });

    expect(screen.getByTestId("presence-dev-count")).toHaveTextContent(
      "(Devs: 2)",
    );
    expect(screen.getByText("WS Live")).toBeInTheDocument();

    // Duplicate branch 409 handling
    await user.click(screen.getByRole("button", { name: /new branch/i }));
    await user.type(screen.getByLabelText(/branch name/i), "main");
    await user.click(screen.getByRole("button", { name: /^create branch$/i }));
    expect(
      await screen.findByText(/branch already exists/i),
    ).toBeInTheDocument();

    // Valid branch creation
    await user.clear(screen.getByLabelText(/branch name/i));
    await user.type(screen.getByLabelText(/branch name/i), "feat/auth");
    await user.click(screen.getByRole("button", { name: /^create branch$/i }));
    await waitFor(() => {
      expect(screen.getByLabelText("Branch")).toHaveValue("feat/auth");
    });

    // Workspace modal creation
    await user.click(screen.getByRole("button", { name: /new workspace/i }));
    await user.type(screen.getByLabelText(/workspace name/i), "Billing Core");
    await user.click(
      screen.getByRole("button", { name: /^create workspace$/i }),
    );
    await waitFor(() => {
      expect(screen.getByLabelText("Workspace")).toHaveValue("ws-2");
    });
  });
});
