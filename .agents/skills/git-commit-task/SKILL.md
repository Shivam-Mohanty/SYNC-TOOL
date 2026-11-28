---
name: git-commit-task
description: The user's "usual git commit task". Use when the user says "run the usual git commit task", "git commit task", or asks to commit current work. Tracks appropriate files, updates .gitignore as needed, asks the user for the commit message, then commits (never pushes).
---

# Git commit task

1. Run `git status --short` to see modified and untracked files.
2. Find files that should not be tracked: `node_modules/`, `.next/`, `dist/`, `build/`, `__pycache__/`, `*.pyc`, `.venv/`, `*.tsbuildinfo`, `.env*`, logs, caches, secrets, large generated artifacts. Check with `git check-ignore <path>`.
3. Add missing patterns to the nearest appropriate `.gitignore` (create one if needed). If an unwanted file is already tracked, run `git rm -r --cached <path>`.
4. **Ask the user for the commit message** (use `ask_question` or plain text). Never invent one or reuse an earlier one. Wait for the answer.
5. Stage the appropriate files (`git add -A` after the ignore step) and run `git commit -m "<message>"`.
6. If the sandbox blocks writing `.git/index.lock` (permission denied), rerun the `git add`/`git commit` step with `BypassSandbox: true`.
7. Do NOT push unless the user explicitly asks. Report the commit hash and a short summary of what was committed and which ignore rules were added.

