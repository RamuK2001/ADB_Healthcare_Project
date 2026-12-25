"""Generate a concise PR review summary with a Databricks AI Gateway model service.

Runs in the PR Review Summary GitHub Actions workflow (.github/workflows/pr-review.yml)
on pull_request events targeting main. Reads pr.diff (written by the workflow),
calls system.ai.gpt-oss-120b via the /ai-gateway/mlflow/v1 Chat Completions route,
and writes summary.md, which the workflow posts as a PR comment.

Requires env vars: DATABRICKS_HOST, DATABRICKS_TOKEN (GitHub repo secrets).
Optional: PR_TITLE, PR_AUTHOR, PR_BODY, GITHUB_STEP_SUMMARY (set by the workflow).
"""
import os
import sys

import requests

MODEL = "system.ai.gpt-oss-120b"
MAX_DIFF_CHARS = 50000


def main() -> int:
    with open("pr.diff", "r", encoding="utf-8", errors="replace") as f:
        diff = f.read()

    truncation_note = ""
    if len(diff) > MAX_DIFF_CHARS:
        truncation_note = (
            f"\n\n*(Diff truncated: showing the first {MAX_DIFF_CHARS:,} "
            f"of {len(diff):,} characters.)*"
        )
        diff = diff[:MAX_DIFF_CHARS]

    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    token = os.environ["DATABRICKS_TOKEN"]
    pr_title = os.environ.get("PR_TITLE", "(untitled)")
    pr_author = os.environ.get("PR_AUTHOR", "unknown")
    pr_body = os.environ.get("PR_BODY", "").strip() or "(no description)"

    resp = requests.post(
        f"{host}/ai-gateway/mlflow/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        json={
            "model": MODEL,
            "max_tokens": 1500,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "You are a senior code reviewer. Given a pull request title, "
                        "description, and diff, write a concise review summary: what the PR "
                        "does, the key changes by area, and 1-5 specific things a reviewer "
                        "should focus on (bugs, security, naming, missed cases). "
                        "Use at most 8 short bullet points, then a one-line risk assessment. "
                        "Plain markdown, no heading larger than ###."
                    ),
                },
                {
                    "role": "user",
                    "content": (
                        f"PR title: {pr_title}\n"
                        f"Author: {pr_author}\n"
                        f"Description: {pr_body}\n\n"
                        f"Diff:\n```\n{diff}\n```"
                    ),
                },
            ],
        },
        timeout=180,
    )
    resp.raise_for_status()
    summary = resp.json()["choices"][0]["message"]["content"].strip()

    header = "## 🤖 Automated PR Review Summary\n"
    with open("summary.md", "w", encoding="utf-8") as f:
        f.write(header + summary + truncation_note + "\n")

    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as f:
            f.write(header + summary + truncation_note + "\n")

    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
