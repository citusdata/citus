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
    """Small wrapper around `gh api` for CI sync and drift checks."""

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

    def get_branch_head_sha(self, repo, branch):
        """Return the head commit SHA of branch, or None on HTTP 404."""
        encoded = urllib.parse.quote(branch, safe="")
        raw = self._api([f"repos/{repo}/branches/{encoded}"], allow_not_found=True)
        if raw is None:
            return None
        return json.loads(raw)["commit"]["sha"]

    def list_tags(self, repo):
        """List all git tag names in a repository across all pages."""
        raw = self._api(["--paginate", "--slurp", f"repos/{repo}/tags?per_page=100"])
        pages = json.loads(raw)
        return [item["name"] for page in pages for item in page]

    def tag_exists(self, repo, tag):
        """Return True if git tag exists in repo, False on HTTP 404."""
        encoded = urllib.parse.quote(tag, safe="")
        raw = self._api([f"repos/{repo}/git/ref/tags/{encoded}"], allow_not_found=True)
        return raw is not None

    def compare_commits_details(self, repo, base_sha, head_sha):
        """Return compare status and changed filenames for head_sha vs base_sha."""
        base_enc = urllib.parse.quote(base_sha, safe="")
        head_enc = urllib.parse.quote(head_sha, safe="")
        raw = self._api([f"repos/{repo}/compare/{base_enc}...{head_enc}"])
        data = json.loads(raw)
        raw_files = data.get("files")
        if raw_files is None:
            files = None
        else:
            files = []
            for item in raw_files:
                files.append(item["filename"])
                if item.get("previous_filename"):
                    files.append(item["previous_filename"])
        return {"status": data["status"], "files": files}

    def compare_commits(self, repo, base_sha, head_sha):
        """Return the GitHub compare status of head_sha relative to base_sha."""
        return self.compare_commits_details(repo, base_sha, head_sha)["status"]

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

    def list_open_issues(self, repo, title=None, creator=None):
        """List open issues (excluding PRs) in repo, optionally filtered."""
        raw = self._api(
            [
                "--paginate",
                "--slurp",
                f"repos/{repo}/issues?state=open&per_page=100",
            ]
        )
        pages = json.loads(raw)
        issues = [
            item
            for page in pages
            for item in page
            if "pull_request" not in item
            and (title is None or item.get("title") == title)
            and (creator is None or (item.get("user") or {}).get("login") == creator)
        ]
        return sorted(issues, key=lambda item: item["number"])

    def create_issue(self, repo, title, body):
        """Open a new GitHub issue and return its JSON payload."""
        raw = self._api(
            [
                "-X",
                "POST",
                f"repos/{repo}/issues",
                "-f",
                f"title={title}",
                "-f",
                f"body={body}",
            ]
        )
        return json.loads(raw)

    def update_issue_body(self, repo, issue_number, body):
        """Replace the body of an existing GitHub issue."""
        raw = self._api(
            [
                "-X",
                "PATCH",
                f"repos/{repo}/issues/{issue_number}",
                "-f",
                f"body={body}",
            ]
        )
        return json.loads(raw)

    def close_issue(self, repo, issue_number, comment=None):
        """Close an issue and optionally post a closing comment."""
        raw = self._api(
            [
                "-X",
                "PATCH",
                f"repos/{repo}/issues/{issue_number}",
                "-f",
                "state=closed",
            ]
        )
        if comment:
            self._api(
                [
                    "-X",
                    "POST",
                    f"repos/{repo}/issues/{issue_number}/comments",
                    "-f",
                    f"body={comment}",
                ]
            )
        return json.loads(raw)
