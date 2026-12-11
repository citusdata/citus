"""Minimal GitHub REST API wrapper built on the `gh api` CLI."""

import json
import subprocess
import urllib.parse


class GitHubApiError(RuntimeError):
    """Raised when a `gh api` call fails."""


def _default_run_gh(args):
    result = subprocess.run(
        ["gh", "api", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    return result.returncode, result.stdout, result.stderr


class GitHubClient:
    """Small wrapper around `gh api` for the endpoints used by CI sync."""

    def __init__(self, run_gh=None):
        self._run_gh = run_gh or _default_run_gh

    def _api(self, args, allow_not_found=False):
        returncode, stdout, stderr = self._run_gh(args)
        if returncode != 0:
            if allow_not_found and "HTTP 404" in stderr:
                return None
            detail = stderr.strip() or f"exit code {returncode}"
            raise GitHubApiError(f"gh api {' '.join(args)} failed: {detail}")
        return stdout

    def fetch_file(self, repo, file_path, ref):
        """Return a UTF-8 file from a repository at ref, or None on HTTP 404."""
        encoded_path = urllib.parse.quote(file_path, safe="/")
        query = urllib.parse.urlencode({"ref": ref})
        return self._api(
            [
                "-H",
                "Accept: application/vnd.github.raw+json",
                f"repos/{repo}/contents/{encoded_path}?{query}",
            ],
            allow_not_found=True,
        )

    def list_branches(self, repo):
        """List all branch names in a repository across all pages."""
        raw = self._api(
            ["--paginate", "--slurp", f"repos/{repo}/branches?per_page=100"]
        )
        pages = json.loads(raw)
        return [item["name"] for page in pages for item in page]

    def compare_commits(self, repo, base_sha, head_sha):
        """Return the GitHub compare status of head_sha relative to base_sha."""
        base_enc = urllib.parse.quote(base_sha, safe="")
        head_enc = urllib.parse.quote(head_sha, safe="")
        raw = self._api([f"repos/{repo}/compare/{base_enc}...{head_enc}"])
        return json.loads(raw)["status"]

    def list_open_prs(self, repo, head_branch, base_branch=None):
        """Return open pull requests from head_branch in repo."""
        owner = repo.split("/", 1)[0]
        params = {
            "state": "open",
            "head": f"{owner}:{head_branch}",
            "per_page": "100",
        }
        if base_branch:
            params["base"] = base_branch
        query = urllib.parse.urlencode(params)
        raw = self._api([f"repos/{repo}/pulls?{query}"])
        return json.loads(raw)

    def create_pull_request(self, repo, head, base, title, body):
        """Open a pull request from head into base and return its JSON payload."""
        raw = self._api(
            [
                "-X",
                "POST",
                f"repos/{repo}/pulls",
                "-f",
                f"head={head}",
                "-f",
                f"base={base}",
                "-f",
                f"title={title}",
                "-f",
                f"body={body}",
            ]
        )
        return json.loads(raw)

    def update_pull_request(self, repo, pr_number, title, body):
        """Update an existing pull request's title and body."""
        raw = self._api(
            [
                "-X",
                "PATCH",
                f"repos/{repo}/pulls/{pr_number}",
                "-f",
                f"title={title}",
                "-f",
                f"body={body}",
            ]
        )
        return json.loads(raw)
