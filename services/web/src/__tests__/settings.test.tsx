import * as React from "react";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import SettingsPage from "@/app/settings/page";
import { MockEventSource, MockWebSocket, installFetchMock } from "@/test/mocks";

vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn() }),
  usePathname: () => "/settings",
  useSearchParams: () => new URLSearchParams(),
}));

describe("R4: Settings — Vault KMS BYOK & API Tokens", () => {
  const origWebSocket = globalThis.WebSocket;
  const origEventSource = globalThis.EventSource;

  beforeEach(() => {
    MockWebSocket.reset();
    MockEventSource.reset();
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
    globalThis.EventSource = MockEventSource as unknown as typeof EventSource;
  });

  afterEach(() => {
    globalThis.WebSocket = origWebSocket;
    globalThis.EventSource = origEventSource;
  });

  it("allows Admin to upload/delete BYOK keys (never exposing raw key) and mint/revoke API tokens", async () => {
    const user = userEvent.setup();
    let keys: Array<{
      provider: string;
      key_hash: string;
      created_by: string;
      created_at: string;
      updated_at: string;
    }> = [];
    let tokens: Array<{
      jti: string;
      name: string;
      user_id: string;
      created_at: string;
      expires_at: string | null;
      revoked_at: string | null;
    }> = [];

    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-admin",
              github_id: 1,
              login: "alice",
              name: "Alice",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core", role: "admin" }],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-1",
                workspace_id: "ws-1",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        match: "/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "main",
            mutation_version: 1,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 0,
            cache_status: { version: 1 },
          },
        }),
      },
      {
        match: "/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
      },
      {
        method: "GET",
        match: "/api/workspaces/ws-1/byok",
        handler: () => ({ body: { keys } }),
      },
      {
        method: "PUT",
        match: "/api/workspaces/ws-1/byok",
        handler: (_url, init) => {
          const body = JSON.parse(String(init?.body));
          const record = {
            provider: body.provider,
            key_hash: "sha256:9f86d081...masked",
            created_by: "u-admin",
            created_at: "2026-11-28T12:00:00Z",
            updated_at: "2026-11-28T12:00:00Z",
          };
          keys = [record];
          return {
            body: {
              provider: body.provider,
              key_hash: record.key_hash,
              updated_at: record.updated_at,
            },
          };
        },
      },
      {
        method: "DELETE",
        match: "/api/workspaces/ws-1/byok/openai",
        handler: () => {
          keys = [];
          return { body: { deleted: true, provider: "openai" } };
        },
      },
      {
        method: "GET",
        match: "/api/workspaces/ws-1/tokens",
        handler: () => ({ body: { tokens } }),
      },
      {
        method: "POST",
        match: "/api/workspaces/ws-1/tokens",
        handler: (_url, init) => {
          const body = JSON.parse(String(init?.body));
          tokens = [
            {
              jti: "11111111-1111-1111-1111-111111111111",
              name: body.name,
              user_id: "u-admin",
              created_at: "2026-11-28T12:00:00Z",
              expires_at: "2026-12-28T12:00:00Z",
              revoked_at: null,
            },
          ];
          return {
            status: 201,
            body: {
              token: "ed25519.jwt.token.once",
              jti: "11111111-1111-1111-1111-111111111111",
              name: body.name,
              expires_at: "2026-12-28T12:00:00Z",
            },
          };
        },
      },
      {
        method: "DELETE",
        match: "/api/workspaces/ws-1/tokens/11111111-1111-1111-1111-111111111111",
        handler: () => {
          tokens = [
            {
              ...tokens[0],
              revoked_at: "2026-11-28T12:05:00Z",
            },
          ];
          return {
            body: {
              revoked: true,
              jti: "11111111-1111-1111-1111-111111111111",
            },
          };
        },
      },
    ]);

    render(<SettingsPage />);

    // Upload BYOK key
    const apiKeyInput = await screen.findByLabelText(/provider api key/i);
    await user.type(apiKeyInput, "sk-secret-raw-never-display");
    await user.click(
      screen.getByRole("button", { name: /save \/ rotate key/i }),
    );

    expect(
      await screen.findByText("sha256:9f86d081...masked"),
    ).toBeInTheDocument();
    expect(apiKeyInput).toHaveValue("");
    expect(
      screen.queryByText(/sk-secret-raw-never-display/i),
    ).not.toBeInTheDocument();

    // Delete BYOK key
    await user.click(
      screen.getByRole("button", { name: /delete openai key/i }),
    );
    await waitFor(() => {
      expect(
        screen.queryByText("sha256:9f86d081...masked"),
      ).not.toBeInTheDocument();
    });

    // Mint API Token
    await user.type(screen.getByLabelText(/token name/i), "ci-agent");
    await user.click(screen.getByRole("button", { name: /mint token/i }));

    expect(
      await screen.findByTestId("minted-token-banner"),
    ).toHaveTextContent("ed25519.jwt.token.once");
    expect(screen.getByText("ci-agent")).toBeInTheDocument();

    // Revoke API Token
    await user.click(screen.getByRole("button", { name: /revoke ci-agent/i }));
    expect(await screen.findByText("Revoked")).toBeInTheDocument();
  });

  it("gates BYOK and API token management for non-Admin (contributor) users", async () => {
    installFetchMock([
      {
        match: "/auth/me",
        handler: () => ({
          body: {
            user: {
              id: "u-contrib",
              github_id: 2,
              login: "dev",
              name: "Dev",
              avatar_url: "",
            },
            workspaces: [{ id: "ws-1", name: "Core", role: "contributor" }],
          },
        }),
      },
      {
        match: /\/api\/workspaces\/ws-1\/branches$/,
        handler: () => ({
          body: {
            branches: [
              {
                id: "br-1",
                workspace_id: "ws-1",
                name: "main",
                mutation_version: 1,
                is_active: true,
              },
            ],
          },
        }),
      },
      {
        match: "/graph",
        handler: () => ({
          body: {
            workspace_id: "ws-1",
            branch_id: "br-1",
            branch_name: "main",
            mutation_version: 1,
            nodes: [],
            edges: [],
            commits: [],
            pending_conflicts_count: 0,
            cache_status: { version: 1 },
          },
        }),
      },
      {
        match: "/conflicts",
        handler: () => ({ body: { conflicts: [] } }),
      },
    ]);

    render(<SettingsPage />);

    const notes = await screen.findAllByRole("note");
    expect(notes).toHaveLength(2);
    expect(notes[0]).toHaveTextContent(/admin role is required/i);
    expect(notes[1]).toHaveTextContent(/admin role is required/i);
    expect(
      screen.queryByRole("button", { name: /save \/ rotate key/i }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /mint token/i }),
    ).not.toBeInTheDocument();
  });
});
