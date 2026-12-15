"""Post the preflight result as ONE pull-request comment, updated in place.

A bot that adds a new comment on every push buries the conversation.
Preflight marks its comment with an HTML marker, finds it on the next
run, and edits it. Uses the token GitHub Actions provides
(``GITHUB_TOKEN``, needs ``pull-requests: write``); standard library only.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

from .preflight import MARKER


class GitHubError(RuntimeError):
    pass


def _call(method: str, url: str, token: str, body: dict | None = None):
    req = urllib.request.Request(
        url, method=method, data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token.strip()}", "Accept": "application/vnd.github+json",
                 "X-GitHub-Api-Version": "2022-11-28", "Content-Type": "application/json",
                 "User-Agent": "vigil-preflight"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        raise GitHubError(f"GitHub {method} {url} -> HTTP {e.code}: {e.read()[:200]!r}") from None


def pr_from_env() -> tuple[str, int]:
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    event = os.environ.get("GITHUB_EVENT_PATH")
    if not repo or not event:
        raise GitHubError("not running in GitHub Actions (GITHUB_REPOSITORY / GITHUB_EVENT_PATH unset)")
    with open(event, encoding="utf-8") as f:
        data = json.load(f)
    number = (data.get("pull_request") or {}).get("number") or data.get("number")
    if not number:
        raise GitHubError("this workflow run isn't for a pull request")
    return repo, int(number)


def upsert_comment(body: str, repo: str, number: int, token: str,
                   api: str | None = None) -> tuple[str, int]:
    """Returns ("created" | "updated", comment id)."""
    api = (api or os.environ.get("GITHUB_API_URL") or "https://api.github.com").rstrip("/")
    for page in range(1, 11):  # up to 1,000 comments
        comments = _call("GET", f"{api}/repos/{repo}/issues/{number}/comments?per_page=100&page={page}",
                         token)
        for c in comments or []:
            if MARKER in (c.get("body") or ""):
                _call("PATCH", f"{api}/repos/{repo}/issues/comments/{c['id']}", token, {"body": body})
                return "updated", c["id"]
        if not comments or len(comments) < 100:
            break
    c = _call("POST", f"{api}/repos/{repo}/issues/{number}/comments", token, {"body": body})
    return "created", c["id"]
