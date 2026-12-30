# flows

Humanfia's [hmz](https://github.com/humanfia/humanize) flows, one directory each. Every flow is
released on its own, as a git tag, and listed in the [flowverse](https://github.com/humanfia/flowverse)
by a flow-ref to its directory here.

Each flow is shown by its name, its `hmz.toml`'s `name`; its id is what refs, tags and
`hmz exec -f` call it by.

| Flow | Id | What it does | Docs |
| --- | --- | --- | --- |
| Ralph Loop | `ralph_loop` | The task again and again, a fresh session every round, until the budget is spent. | [docs](ralph_loop/README.md) |
| Stateful Ralph Loop | `stateful_ralph` | The Ralph Loop with memory: the task again and again in one session that remembers every round. | [docs](stateful_ralph/README.md) |
| Continue Loop | `continue_loop` | The task once, then "continue" in the same session until the budget is spent. | [docs](continue_loop/README.md) |
| Goal | `goal` | The harness's own /goal: the task set once as the agent's goal, worked until it is met or the budget is spent. | [docs](goal/README.md) |
| Flame-Chase | `flame_chase` | Two agents take turns on the same task, each turn a fresh session, until the budget is spent. | [docs](flame_chase/README.md) |
| Flame-Chasoid | `flame_chasoid` | Flame-Chase variants and the fixed Git PR Braid pilot. | [docs](flame_chasoid/README.md) |
| Braid | `braid` | Parallel exploration with group boards, an on-demand global dashboard, direct requests, autonomous local synthesis and asynchronous escalation. | [docs](braid/README.md) |
| RLAR | `rlar` | An actor works in one session until a fresh reviewer, reading the repository each round, says the task is done. | [docs](rlar/README.md) |
| RLCR | `humanize1` | PolyArch/humanize's gen-idea, gen-plan and RLCR loops: plan first, then build under review. | [docs](humanize1/README.md) |

## Install

In `hmz`, open `/flows`, go to **Flowverses** and install a flow from the official flowverse; or
run one straight from here at a release, `hmz exec -f git+https://github.com/humanfia/flows@ralph_loop-v0.2.0#ralph_loop ...`.

## Layout

```text
<flow>/            the flow, with its README: what its flow-ref's `#<flow>` names, and all hmz installs
<flow>/hmz.toml    what the flow is and the entries it is called by
tests/<flow>/      its tests; tests/doubles.py and tests/conftest.py are shared
```

A flow imports nothing from outside its own directory, since that directory is all hmz copies.

Each flow's `hmz.toml` describes it to hmz releases that read the format: its `id` (the
name it is called by), `name`, `description`, `url`, and one `[entries.<key>]` table per
flow it can be called as, `<id>:<key>`, with `function = "<module>:<attr>"` naming a
`@flow` relative to the flow's directory (`__init__` is its `__init__.py`). A flow with one
entry is called by its `id` alone. Earlier hmz releases ignore the file and import the
directory as before. `tests/test_manifests.py` checks every manifest.

## Releasing

A release is a SemVer tag on `main` prefixed with the flow, `<flow>-v<version>` such as
`ralph_loop-v0.2.0`, pushed by a maintainer: the minor version for a feature or a change to
what a flow takes, the patch version for a fix. Nothing else changes. The flowverse lists each
flow by a flow-ref under its `verse/`, `url = "git+https://github.com/humanfia/flows#<flow>"`,
and hmz takes the flow's versions from this repository's tags, installing the newest that is
not a prerelease (`-rc.1`) unless told otherwise.

hmz releases that do not read `hmz.toml` list the flowverse's older index,
`flows/<flow>/<version>/flow.yaml`, instead. It is frozen at the versions released before
`hmz.toml`; those versions hold none, so a newer hmz lists their tags but refuses to install them.

The versions released before the flows moved here keep their original commits, which this
repository's history holds, and their original tags under the `<flow>-` prefix.

## Development

```sh
uv sync
uv run pytest --ignore=tests/flame_chasoid
uv run --no-default-groups --group dev --group hmz-flame-chasoid pytest tests/flame_chasoid
uv run ruff check && uv run ruff format --check
```

`flame_chasoid` is tested against the hmz the flowverse installs with; the other flows' tests
still read their declared interface as an earlier hmz reports it, so they run against that one.

## License

[Apache-2.0](LICENSE) © Humanfia
