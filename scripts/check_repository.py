"""Fail if Git includes known private paths or likely credential material.

Checks candidate working-tree files and staged/tracked blobs. Never prints
matched credential contents. This is a lightweight guard, not a full security audit.
"""

import re
import subprocess
from pathlib import Path

from dotenv import dotenv_values

SIGNATURES = (
    re.compile(rb"-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----"),
    re.compile(rb"AIza[0-9A-Za-z_-]{35}"),
    re.compile(rb"(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})"),
    re.compile(rb'"type"\s*:\s*"service_account"'),
    re.compile(rb"(?:AKIA|ASIA)[A-Z0-9]{16}"),
)
PRIVATE_ROOTS = {
    "data",
    "secrets",
    ".venv",
    ".airflow-venv",
    "generated_images",
    "context.pdf",
}


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args])


def paths(*args: str) -> set[str]:
    return {path.decode("utf-8") for path in git("ls-files", "-z", *args).split(b"\0") if path}


def main() -> None:
    root = Path(git("rev-parse", "--show-toplevel").decode().strip())
    tracked = paths("--cached")
    candidates = tracked | paths("--others", "--exclude-standard")
    problems = {
        f"{name}: tracked despite ignore rules" for name in paths("-ci", "--exclude-standard")
    }
    private_env = root / ".env"
    local_values = dotenv_values(private_env, interpolate=False) if private_env.is_file() else {}
    secret_values = [
        value.encode()
        for key, value in local_values.items()
        if value
        and len(value) >= 10
        and (key == "MEC360_GCP_PROJECT" or key.endswith(("_KEY", "_TOKEN", "_PASSWORD")))
    ]
    for name in sorted(candidates):
        path = root / name
        if Path(name).parts[0] in PRIVATE_ROOTS or (
            path.name.startswith(".env") and path.name != ".env.example"
        ):
            problems.add(f"{name}: private runtime path")
            continue
        if path.is_symlink():
            problems.add(f"{name}: review symlink before publishing")
            continue
        versions = []
        if path.is_file():
            versions.append(path.read_bytes())
        if name in tracked:
            versions.append(git("show", f":{name}"))
        if any(len(content) > 10 * 1024 * 1024 for content in versions):
            problems.add(f"{name}: exceeds 10 MiB; review before publishing")
        if any(
            any(pattern.search(content) for pattern in SIGNATURES)
            or any(secret in content for secret in secret_values)
            for content in versions
        ):
            problems.add(f"{name}: possible private credential or local project ID")
    if problems:
        print("\n".join(sorted(problems)))
        raise SystemExit(1)
    print(f"Repository safety checks passed ({len(candidates)} candidate files).")


if __name__ == "__main__":
    main()
