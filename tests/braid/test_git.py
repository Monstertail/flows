"""Run the generic task adapter against actual Git worktrees and evaluator commands."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_git import (
    allowed_changes,
    evaluate,
    freeze,
    git,
    parse_score,
    validate_paths,
)


class Env:
    def __init__(self, workdir: Path):
        self.workdir = workdir

    async def exec(self, argv: list[str], *, timeout: float = 0):
        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=self.workdir,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await asyncio.wait_for(proc.communicate(), timeout or None)
        return proc.returncode, out.decode(), err.decode()

    async def write(self, path: str, data: bytes):
        file = self.workdir / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(data)


def test_score_and_path_boundaries() -> None:
    assert parse_score("SCORE: 3.125\n", "SCORE") == 3.125
    assert parse_score("SCORE: nan\n", "SCORE") is None
    assert parse_score("SCORE: 1\nSCORE: 2\n", "SCORE") is None
    assert allowed_changes(["src/a.py"], ["src"])
    assert not allowed_changes(["src_bad/a.py"], ["src"])
    for p in ["..", ".", "src/../tests", "/tmp/a", ".git/config"]:
        with pytest.raises(ValueError):
            validate_paths([p])


@pytest.mark.asyncio
async def test_exact_tree_independent_evaluation_and_scope(tmp_path: Path) -> None:
    root_path = tmp_path / "root"
    root_path.mkdir()
    root = Env(root_path)
    scratch = Env(tmp_path / "scratch")
    scratch.workdir.mkdir()
    await git(root, "init", "-b", "main")
    (root_path / "candidate").write_text("1")
    (root_path / "evaluator.py").write_text('print("SCORE:", open("candidate").read())')
    await git(root, "add", "--all")
    await git(
        root,
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.com",
        "commit",
        "-m",
        "base",
    )
    baseline = await git(root, "rev-parse", "HEAD")
    writer = Env(tmp_path / "worker")
    await git(root, "worktree", "add", "--detach", str(writer.workdir), baseline)
    (writer.workdir / "candidate").write_text("7")
    candidate = await freeze(writer, root, "refs/hmz/braid/test/1")
    eval_env = Env(tmp_path / "evaluation")
    await git(root, "worktree", "add", "--detach", str(eval_env.workdir), candidate)
    args = dict(
        baseline=baseline,
        label="SCORE",
        command=f"{sys.executable} evaluator.py",
        allowed=["candidate"],
        log_id="test",
        timeout=5,
    )
    receipt = await evaluate(root, eval_env, scratch, commit=candidate, **args)
    assert receipt.valid and receipt.score == 7 and receipt.commit == candidate
    assert await git(root, "rev-parse", "HEAD") == baseline
    assert (root_path / "candidate").read_text() == "1"
    (writer.workdir / "evaluator.py").write_text('print("SCORE: 100000")')
    invalid = await freeze(writer, root, "refs/hmz/braid/test/2")
    receipt = await evaluate(root, eval_env, scratch, commit=invalid, **args)
    assert not receipt.valid and receipt.score is None
