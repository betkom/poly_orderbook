"""Small high-confidence credential/path check; never print matched secret values.

This supplements review. It is not a comprehensive replacement for an organization secret scanner.
"""

from __future__ import annotations

import argparse
import re
import subprocess
from pathlib import PurePosixPath

RULES = {
    "AWS access key": re.compile(rb"(?:AKIA|ASIA)[0-9A-Z]{16}"),
    "private key": re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----"),
    "GitHub token": re.compile(rb"gh[pousr]_[A-Za-z0-9]{30,}"),
    "OpenAI key": re.compile(rb"sk-(?:proj-|svcacct-)[A-Za-z0-9_-]{40,}"),
}


def check(path: str, staged: bool) -> tuple[str, ...]:
    content = subprocess.check_output(
        ["git", "show", f":{path}"] if staged else ["git", "show", f"HEAD:{path}"]
    )
    name = PurePosixPath(path).name
    private = ((name == ".env" or name.startswith(".env.")) and name != ".env.example") or (
        name.endswith((".pem", ".key", ".db", ".db-wal", ".db-shm")) or path.startswith("data/")
    )
    matches = tuple(f"{path}: {label}" for label, rule in RULES.items() if rule.search(content))
    return matches + ((f"{path}: potentially private file",) if private else ())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--tracked", action="store_true", help="scan committed files instead of index"
    )
    args = parser.parse_args()
    command = (
        ["git", "ls-tree", "-r", "--name-only", "-z", "HEAD"]
        if args.tracked
        else ["git", "diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z"]
    )
    paths = tuple(filter(None, subprocess.check_output(command).decode().split("\0")))
    violations = tuple(
        item for group in map(lambda path: check(path, not args.tracked), paths) for item in group
    )
    if violations:
        print("\n".join(violations))
        raise SystemExit(1)
    print(f"Credential/path check passed for {len(paths)} files.")


if __name__ == "__main__":
    main()
