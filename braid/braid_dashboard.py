"""Read-only dashboard projections. Component membership never grants report access."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from html import escape

from braid_context import GLOBAL_DIGEST, encode
from braid_state import Discovery, Receipt, SearchState, Task

_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Braid · Search dashboard</title>
<style>
:root {color-scheme:light dark;--ink:#165543;--line:#d0dcdc;--tile:#f1f8f7}
@media (prefers-color-scheme:dark) {
 :root {--ink:#97e2dc;--line:#415656;--tile:#172c2c}
}
body {font:15px/1.55 system-ui,sans-serif;margin:2rem auto;padding:0 4%;max-width:64rem;
 overflow-wrap:anywhere;font-variant-numeric:tabular-nums}
a,h1,strong {color:var(--ink)}
h1,h2,p {margin:.4rem 0}
header {margin-bottom:1.5rem;border-top:4px solid var(--ink);padding-top:1rem}
h2 {font-size:1.2rem;color:var(--ink)}
section {background:var(--tile);border-radius:.6rem;padding:.8rem 1rem;margin:.75rem 0}
details {border-top:1px solid var(--line);margin-top:.5rem}
details details {margin-left:1rem}
summary {cursor:pointer;padding:.6rem 0}
summary:hover {text-decoration:underline}
article {padding:.5rem 0 .5rem 1rem;border-left:2px solid var(--line);margin:.5rem 0}
article:target {border-color:var(--ink)}
code {font-size:.9em}
</style></head><body>"""


def _excerpt(text: str) -> str:
    return text if len(text) <= 180 else text[:179] + "…"


def _score(receipt: Receipt | None) -> str:
    if receipt is None:
        return "unmeasured"
    return f"score {receipt.score}" if receipt.valid else "invalid"


def _winner(rows: Iterable[Discovery], direction: str) -> Discovery | None:
    valid = (row for row in rows if row.receipt and row.receipt.valid)
    choose = min if direction == "minimize" else max
    return choose(valid, key=lambda row: row.receipt.score, default=None)


def _best_card(winner: Discovery | None) -> dict | None:
    if winner is None:
        return None
    return {"report": winner.id, "score": winner.receipt.score}


def _links(ids: list[str]) -> str:
    return " ".join(f'<a href="#{escape(key)}">{escape(key)}</a>' for key in ids)


def _count(number: int, unit: str) -> str:
    return f"{number} {unit}" + ("" if number == 1 else "s")


def _task_html(task: Task, history: list[Discovery]) -> str:
    sources = f"<p>Based on {_links(task.sources)}</p>" if task.sources else ""
    rows = [
        f'<article id="{escape(item.id)}"><strong>{_links([item.id])}</strong>'
        f" · {_score(item.receipt)} · <code>{escape(item.commit)}</code>"
        f"<p>{escape(_excerpt(item.report.summary))}</p></article>"
        for item in history
    ]
    return (
        f'<details id="{escape(task.id)}"><summary>{escape(task.id)} · {task.kind} · {task.status}'
        f" · {_count(task.turns, 'turn')}<br>{escape(_excerpt(task.objective))}</summary>"
        f"{sources}{''.join(rows)}</details>"
    )


def _counts(stats: Counter, best: Discovery | None) -> str:
    return (
        f"{stats['running']} running · {stats['ready']} ready · "
        f"{stats['blocked']} blocked · {stats['paused']} paused · {_count(stats['reports'], 'report')}"
        + (f" · best {_score(best.receipt)} · {_links([best.id])}" if best else "")
    )


def _request_views(search: SearchState) -> tuple[dict, dict, str]:
    """Index each ticket once. Only the operator sees the full requester list."""
    if not search.limits.group_requests:
        return {}, {}, ""
    groups = {group_id: {"requests": {}} for group_id in search.groups}
    counts = Counter(open=0, claimed=0, resolved=0)
    rows = []
    for ticket in search.requests.values():
        counts[ticket.status] += 1
        metadata = ticket.metadata()
        participants = {search.tasks[tid].group_id for tid in ticket.requesters}
        participants.add(ticket.to_group)
        for group_id in participants:
            groups[group_id]["requests"][ticket.id] = metadata

        rows.append(
            f'<article id="{escape(ticket.id)}"><strong>{_links([ticket.id])}</strong>'
            f" · {escape(ticket.status)}<br>{_links(ticket.requesters)} → {escape(ticket.to_group)}"
            + (f" · owner {_links([ticket.owner])}" if ticket.owner else "")
            + (
                f" · result {_links([ticket.result.report_id])}"
                if ticket.result
                else ""
            )
            + "</article>"
        )
    summary = " · ".join(f"{n} {status}" for status, n in counts.items())
    html = (
        "<section><h2>Cross-group requests</h2>"
        f"<details><summary>{summary}</summary>{''.join(rows)}</details></section>"
    )
    return groups, {"request_counts": counts}, html


def dashboard_views(
    search: SearchState, *, global_digest: bool = False
) -> dict[str, str]:
    """Render the operator snapshot, policy index and per-group worker views.

    Whitelist every field. In particular, never copy inboxes, prompts or raw
    evaluator output. Group views list exact imports, without expanding siblings.
    """
    views = {}
    groups = defaultdict(list)
    tasks = defaultdict(list)
    history = defaultdict(list)
    newest = {}
    conflicts = Counter()
    digest_groups = {}
    for group_id, group in search.groups.items():
        groups[group.component].append(group_id)
    for task in search.tasks.values():
        tasks[task.group_id].append(task)
    for item in search.reports.values():
        history[item.task_id].append(item)
        if global_digest:
            # Publication order, independent of task order or generation number.
            newest[item.origin_group_id] = item
            conflicts[item.origin_group_id] += len(
                item.references.get("contradicts", [])
            )

    overview = {}
    group_requests, request_stats, request_html = _request_views(search)
    sections = [request_html]
    for name, members in groups.items():
        component = Counter()
        lanes = {}
        winners = []
        rows = []
        for group_id in members:
            group_tasks = tasks[group_id]
            first_writer = search.groups[group_id].first_writer
            stats = Counter(task.status for task in group_tasks)
            stats["turns"] = search.groups[group_id].turns
            local = {d.id: d for t in group_tasks for d in history[t.id]}
            visible = local.keys() | set(search.imports[group_id])
            stats["reports"] = len(local)
            component.update(stats)
            winner = _winner(local.values(), search.direction)
            if winner:
                winners.append(winner)
            latest = [task.last_report for task in group_tasks if task.last_report]
            lanes[group_id] = {
                "counts": stats,
                "first_writer": first_writer,
                "latest": latest,
                "best": _best_card(winner),
                "imports": len(search.imports[group_id]),
            }
            if global_digest:
                last = newest.get(group_id)
                digest_groups[group_id] = {
                    "component": name,
                    "counts": stats,
                    "best": _best_card(winner),
                    "latest": last.id if last else None,
                    "contradictions": conflicts[group_id],
                }
                # Never substitute a private summary or carry a stale note forward.
                if last and last.report.global_note:
                    digest_groups[group_id]["global_note"] = last.report.global_note
            cards = {}
            for task in group_tasks:
                item = local.get(task.last_report)
                card = {
                    "kind": task.kind,
                    "objective": _excerpt(task.objective),
                    "status": task.status,
                    "turns": task.turns,
                    "sources": [key for key in task.sources if key in visible],
                    "last_report": item.id if item else None,
                }
                if item:
                    card["summary"] = _excerpt(item.report.summary)
                    card["receipt"] = (
                        {
                            "score": item.receipt.score if item.receipt.valid else None,
                            "valid": item.receipt.valid,
                        }
                        if item.receipt
                        else None
                    )
                cards[task.id] = card
            views[f"dashboard-{group_id}.json"] = encode(
                {
                    "run_id": search.run_id,
                    "component": name,
                    "first_writer": first_writer,
                    "group_id": group_id,
                    "counts": stats,
                    "tasks": cards,
                    "imports": search.imports[group_id],
                    **group_requests.get(group_id, {}),
                }
            )
            imports = _links(search.imports[group_id])
            content = "".join(_task_html(t, history[t.id]) for t in group_tasks)
            rows.append(
                f"<details><summary><strong>{escape(group_id)}</strong> · {_counts(stats, winner)}"
                f" · {_count(stats['turns'], 'turn')}</summary><p>First writer · {first_writer}</p>"
                + (f"<p>Imported reports · {imports}</p>" if imports else "")
                + content
                + "</details>"
            )
        top = _winner(winners, search.direction)
        overview[name] = {"counts": component, "best": _best_card(top), "groups": lanes}
        sections.append(
            f"<section><h2>{escape(name)}</h2><p>{_counts(component, top)}</p>"
            f"{''.join(rows)}</section>"
        )

    best = search.best
    pending = len(search.pending_decisions)
    if global_digest:
        views[GLOBAL_DIGEST] = encode(
            {
                "direction": search.direction,
                "best_score": best.score if best and best.valid else None,
                "pending_decisions": pending,
                "groups": digest_groups,
                **request_stats,
            }
        )
    views["dashboard.json"] = encode(
        {
            "run_id": search.run_id,
            "direction": search.direction,
            "best": {"commit": best.commit, "score": best.score} if best else None,
            "pending_decisions": pending,
            "components": overview,
            **request_stats,
        }
    )
    views["dashboard.html"] = (
        _PAGE + f"<header>Braid · {escape(search.run_id)}<h1>Search dashboard</h1>"
        f"<strong>Best · {_score(best)}</strong> · {search.direction}"
        + (f" · <code>{escape(best.commit)}</code>" if best else "")
        + f"<p>{_count(len(groups), 'component')} · {_count(len(search.groups), 'group')} · "
        f"{_count(len(search.tasks), 'task')} · {_count(pending, 'pending decision')}</p>"
        "<small>Snapshot · Reload for updates. Summaries are worker claims. "
        "Local scores use valid receipts from each group's own work.</small></header>"
        + "".join(sections)
        + "</body></html>"
    )
    return views
