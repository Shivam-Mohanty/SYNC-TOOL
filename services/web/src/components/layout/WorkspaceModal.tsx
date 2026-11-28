"use client";

import * as React from "react";
import { ApiError } from "@/lib/api";
import { useAuthStore } from "@/stores/auth-store";
import { useWorkspaceStore } from "@/stores/workspace-store";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";

interface WorkspaceModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function WorkspaceModal({ open, onOpenChange }: WorkspaceModalProps) {
  const [name, setName] = React.useState("");
  const [submitting, setSubmitting] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);

  const createWorkspace = useWorkspaceStore((s) => s.createWorkspace);
  const addWorkspaceMembership = useAuthStore((s) => s.addWorkspaceMembership);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = name.trim();
    if (!trimmed) {
      setError("Workspace name is required.");
      return;
    }
    setSubmitting(true);
    setError(null);
    try {
      const { workspace } = await createWorkspace(trimmed);
      addWorkspaceMembership(workspace);
      setName("");
      onOpenChange(false);
    } catch (err) {
      setError(
        err instanceof ApiError
          ? err.message
          : err instanceof Error
            ? err.message
            : "Failed to create workspace",
      );
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Create Workspace</DialogTitle>
          <DialogDescription>
            Creates a new isolated knowledge graph workspace with a default{" "}
            <code className="text-sky-300">main</code> branch.
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="space-y-1.5">
            <label
              htmlFor="workspace-name-input"
              className="block text-xs font-medium text-slate-300"
            >
              Workspace Name
            </label>
            <Input
              id="workspace-name-input"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="e.g. payments-platform"
              maxLength={255}
              autoFocus
            />
          </div>
          {error && (
            <p role="alert" className="text-xs text-rose-400">
              {error}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <Button
              type="button"
              variant="ghost"
              onClick={() => onOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={submitting}>
              {submitting ? "Creating..." : "Create Workspace"}
            </Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}

interface BranchModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

export function BranchModal({ open, onOpenChange }: BranchModalProps) {
  const [name, setName] = React.useState("");
  const [submitting, setSubmitting] = React.useState(false);
  const [error, setError] = React.useState<string | null>(null);

  const createBranch = useWorkspaceStore((s) => s.createBranch);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = name.trim();
    if (!trimmed) {
      setError("Branch name is required.");
      return;
    }
    setSubmitting(true);
    setError(null);
    try {
      await createBranch(trimmed);
      setName("");
      onOpenChange(false);
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setError(err.message || "Branch already exists");
      } else {
        setError(
          err instanceof ApiError
            ? err.message
            : err instanceof Error
              ? err.message
              : "Failed to create branch",
        );
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Create Branch</DialogTitle>
          <DialogDescription>
            Create a context branch (e.g.{" "}
            <code className="text-sky-300">feat/stripe-v3</code>).
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="space-y-1.5">
            <label
              htmlFor="branch-name-input"
              className="block text-xs font-medium text-slate-300"
            >
              Branch Name
            </label>
            <Input
              id="branch-name-input"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="e.g. feat/auth-v2"
              maxLength={100}
              autoFocus
            />
          </div>
          {error && (
            <p role="alert" className="text-xs text-rose-400">
              {error}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <Button
              type="button"
              variant="ghost"
              onClick={() => onOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={submitting}>
              {submitting ? "Creating..." : "Create Branch"}
            </Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}
