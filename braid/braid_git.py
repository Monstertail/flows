"""A small Git-backed task adapter. All measurement is outside model self-reports."""

from __future__ import annotations

import hashlib
import math
import re
import shlex
from pathlib import PurePosixPath
from typing import Any

from braid_state import Receipt


async def git(env: Any, *args: str) -> str:
    code, out, err = await env.exec(["git", *args])
    if code:
        raise RuntimeError(f"git {args[0]} failed: {err[-2000:]}")
    return out.strip()


async def freeze(env: Any, root: Any, ref: str) -> str:
    code, _, _ = await env.exec(["git", "symbolic-ref", "-q", "HEAD"])
    if code != 1:
        raise RuntimeError("worker must leave its worktree detached")
    await git(env, "add", "--all")
    await git(
        env,
        "-c",
        "user.name=Braid",
        "-c",
        "user.email=braid@localhost",
        "commit",
        "--allow-empty",
        "--no-gpg-sign",
        "-m",
        "Braid candidate",
    )
    commit = await git(env, "rev-parse", "HEAD")
    await git(root, "update-ref", ref, commit)
    return commit


def validate_paths(paths: list[str]) -> None:
    for name in paths:
        path = PurePosixPath(name)
        if (
            not name
            or path.is_absolute()
            or not path.parts
            or ".." in path.parts
            or ".git" in path.parts
            or ".hmz" in path.parts
            or "\\" in name
        ):
            raise ValueError(f"unsafe allowed path: {name}")


def allowed_changes(changes: list[str], allowed: list[str]) -> bool:
    return all(
        any(
            path == prefix or path.startswith(prefix.rstrip("/") + "/")
            for prefix in allowed
        )
        for path in changes
    )


def parse_score(stdout: str, label: str) -> float | None:
    matches = re.findall(rf"(?m)^\s*{re.escape(label)}:\s*([^\s]+)\s*$", stdout)
    if len(matches) != 1:
        return None
    try:
        score = float(matches[0])
    except ValueError:
        return None
    return score if math.isfinite(score) else None


async def evaluate(
    root: Any,
    env: Any,
    scratch: Any,
    *,
    baseline: str,
    commit: str,
    label: str,
    command: str,
    allowed: list[str],
    log_id: str,
    timeout: float,
) -> Receipt:
    code, raw, err = await root.exec(
        ["git", "diff", "--name-only", "--no-renames", "-z", baseline, commit]
    )
    if code:
        raise RuntimeError(f"could not check candidate paths: {err[-2000:]}")
    changed = [name for name in raw.split("\x00") if name]
    if not allowed_changes(changed, allowed):
        return Receipt(
            commit=commit, valid=False, evidence="candidate changed disallowed paths"
        )
    if await git(env, "rev-parse", "HEAD") != commit:
        raise RuntimeError("evaluation checkout does not match candidate")
    code, stdout, stderr = await env.exec(shlex.split(command), timeout=timeout)
    # Preserve the complete measurement output separately from the model context.
    data = (stdout + "\n--- stderr ---\n" + stderr).encode()
    path = f"evaluation/{log_id}.txt"
    await scratch.write(path, data)
    digest = hashlib.sha256(data).hexdigest()
    clean = await git(env, "rev-parse", "HEAD") == commit and not await git(
        env, "status", "--porcelain", "--untracked-files=no"
    )
    score = parse_score(stdout, label)
    valid = code == 0 and clean and score is not None
    return Receipt(
        commit=commit,
        valid=valid,
        score=score if valid else None,
        evidence=f"{scratch.workdir}/{path} sha256={digest} exit={code} clean={clean}",
    )
