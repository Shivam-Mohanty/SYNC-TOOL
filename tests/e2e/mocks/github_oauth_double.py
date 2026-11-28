from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass


class GitHubUpstreamError(Exception):
    """Raised when the GitHub OAuth2 / User API double simulates an upstream failure."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


@dataclass
class GitHubUserProfile:
    github_id: int
    login: str
    name: str | None = None
    avatar_url: str | None = None

    def to_api_dict(self) -> dict[str, object]:
        return {
            "id": self.github_id,
            "login": self.login,
            "name": self.name,
            "avatar_url": self.avatar_url,
        }


class GitHubOAuthDouble:
    """Stateful RFC 6749 GitHub OAuth2 & /user API simulator."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._next_github_id = 100001
        self._users_by_login: dict[str, GitHubUserProfile] = {}
        self._users_by_id: dict[int, GitHubUserProfile] = {}
        self._codes: dict[str, int] = {}
        self._tokens: dict[str, int] = {}
        self.github_down: bool = False
        self.github_error_code: int | None = None

    def register_user(
        self,
        login: str,
        name: str | None = None,
        avatar_url: str | None = None,
        github_id: int | None = None,
    ) -> GitHubUserProfile:
        with self._lock:
            if github_id is None:
                existing = self._users_by_login.get(login)
                if existing is not None:
                    github_id = existing.github_id
                else:
                    github_id = self._next_github_id
                    self._next_github_id += 1
            else:
                self._next_github_id = max(self._next_github_id, int(github_id) + 1)

            profile = GitHubUserProfile(
                github_id=int(github_id),
                login=login,
                name=name,
                avatar_url=avatar_url,
            )
            # Remove stale login key if github_id changed its login handle
            prev = self._users_by_id.get(profile.github_id)
            if prev is not None and prev.login != login:
                self._users_by_login.pop(prev.login, None)

            self._users_by_login[login] = profile
            self._users_by_id[profile.github_id] = profile
            return profile

    def issue_code(self, login_or_github_id: str | int) -> str:
        with self._lock:
            profile: GitHubUserProfile | None
            if isinstance(login_or_github_id, int):
                profile = self._users_by_id.get(login_or_github_id)
            else:
                profile = self._users_by_login.get(str(login_or_github_id))
            if profile is None:
                raise KeyError(f"Unregistered GitHub user: {login_or_github_id!r}")
            code = f"gh_code_{uuid.uuid4().hex}"
            self._codes[code] = profile.github_id
            return code

    def exchange_code(self, code: str) -> str:
        with self._lock:
            if self.github_down:
                raise GitHubUpstreamError(502, "github oauth upstream unavailable")
            if self.github_error_code is not None:
                raise GitHubUpstreamError(
                    self.github_error_code, f"github oauth error {self.github_error_code}"
                )
            github_id = self._codes.pop(code, None)
            if github_id is None:
                raise GitHubUpstreamError(401, "invalid or expired authorization code")
            token = f"gho_{uuid.uuid4().hex}"
            self._tokens[token] = github_id
            return token

    def get_user(self, access_token: str) -> dict[str, object]:
        with self._lock:
            if self.github_down:
                raise GitHubUpstreamError(502, "github api upstream unavailable")
            if self.github_error_code is not None:
                raise GitHubUpstreamError(
                    self.github_error_code, f"github api error {self.github_error_code}"
                )
            github_id = self._tokens.get(access_token)
            if github_id is None:
                raise GitHubUpstreamError(401, "bad github access token")
            profile = self._users_by_id[github_id]
            return profile.to_api_dict()

    def clear(self) -> None:
        with self._lock:
            self._next_github_id = 100001
            self._users_by_login.clear()
            self._users_by_id.clear()
            self._codes.clear()
            self._tokens.clear()
            self.github_down = False
            self.github_error_code = None
