"""Read-only discovery selection and retrieval, using only the standard library.

The catalog is a derived view of HMZ's durable state. Selection never acknowledges
delivery or follows evidence links. Budgets count serialized UTF-8 JSON bytes,
not tokens. A card is an excerpt; use ``get`` or paginated ``read`` for its source.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from itertools import islice
from pathlib import Path
from typing import Any

DEFAULT_BYTES = 24_576
GLOBAL_DIGEST = "dashboard-global.json"
_RELATIONS = ("used_sources", "supersedes", "contradicts")
_STOP_WORDS = (
    "a an and are as at be been but by can could do does for from had has have "
    "how i if in into is it its may of on or our should that the their them there "
    "these they this those to was we were what when where which while who will "
    "with would you your use using explore investigate optimize optimization "
    "experiment experiments task tasks finding findings evidence"
)
_STOP = frozenset(_STOP_WORDS.split())


def encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def byte_size(value: Any) -> int:
    return len(encode(value).encode("utf-8"))


def _validate_budget(max_bytes: int, limit: int) -> None:
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 256:
        raise ValueError("max_bytes must be an integer of at least 256")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 0 <= limit <= 1000:
        raise ValueError("limit must be an integer between 0 and 1000")


def digest_page(
    digest: dict, offset: int = 0, *, max_bytes: int = DEFAULT_BYTES
) -> dict:
    """Read up to eight whole groups from the compact worker projection."""
    _validate_budget(max_bytes, 0)
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("dashboard offset must be a nonnegative integer")
    if (
        not isinstance(digest, dict)
        or "best_score" not in digest
        or not isinstance(digest.get("groups"), dict)
    ):
        raise ValueError("invalid global dashboard")
    groups = digest["groups"]
    start = min(offset, len(groups))
    rows = dict(islice(groups.items(), start, start + 8))
    # Keep every score, ID and note intact. Advance by the actual number sent.
    while True:
        end = start + len(rows)
        page = {
            **digest,
            "groups": rows,
            "next_offset": end if end < len(groups) else None,
        }
        if byte_size(page) <= max_bytes:
            return page
        if len(rows) <= 1:
            raise ValueError("global dashboard page cannot fit max_bytes")
        rows.popitem()


def _reports(catalog: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    if not isinstance(catalog, Mapping):
        raise ValueError("catalog must be a JSON object")
    records = catalog.get("reports", {})
    if not isinstance(records, dict) or any(
        not isinstance(key, str)
        or not isinstance(value, dict)
        or value.get("id") != key
        or not isinstance(value.get("report"), dict)
        for key, value in records.items()
    ):
        raise ValueError("catalog reports must map discovery IDs to discovery objects")
    for record in records.values():
        report = record["report"]
        if not isinstance(report.get("scope", {}), dict):
            raise ValueError("discovery scope must be an object")
        _scope(report.get("scope", {}))
        if "references" in record and not isinstance(record["references"], dict):
            raise ValueError("discovery references must be an object")
        if record.get("receipt") is not None and not isinstance(
            record["receipt"], dict
        ):
            raise ValueError("discovery receipt must be an object or null")
    return records


def _scope_status(
    record: dict, scope: Mapping[str, str]
) -> tuple[list[str], list[str]]:
    declared = record["report"].get("scope", {})
    conflict = [
        key
        for key, value in scope.items()
        if key in declared and declared[key] != value
    ]
    missing = [key for key in scope if key not in declared]
    return conflict, missing


def _scope(scope: Mapping[str, str] | None) -> dict[str, str]:
    if scope is None:
        return {}
    if not isinstance(scope, Mapping) or any(
        not isinstance(key, str) or not key or not isinstance(value, str)
        for key, value in scope.items()
    ):
        raise ValueError("scope must contain nonempty string keys and string values")
    return dict(scope)


def _terms(query: str) -> list[str]:
    return list(
        dict.fromkeys(
            word
            for word in re.findall(r"[\w.-]+", query.casefold())
            if len(word) > 1 and word not in _STOP
        )
    )


def _selection_metadata(query: str, scope: dict[str, str]) -> dict:
    terms = _terms(query)
    kept = [term for term in terms if len(term.encode("utf-8")) <= 64][:16]
    return {
        "requested_scope": scope,
        "query_terms": kept,
        "query_terms_omitted": len(terms) - len(kept),
    }


def _text(record: dict) -> str:
    report = record["report"]
    return encode(
        {
            "id": record["id"],
            "task": record.get("task_id"),
            "commit": record.get("commit"),
            "summary": report.get("summary", ""),
            "findings": report.get("findings", []),
            "tags": report.get("tags", []),
            "scope": report.get("scope", {}),
            "evidence_refs": report.get("evidence_refs", []),
        }
    ).casefold()


def _rank(
    records: dict[str, dict], query: str
) -> tuple[dict[str, float], dict[str, list[str]]]:
    terms = _terms(query)
    texts = {key: _text(value) for key, value in records.items()}
    weights = {
        term: 1
        + math.log(
            (len(texts) + 1) / (1 + sum(term in text for text in texts.values()))
        )
        for term in terms
    }
    matches = {
        key: [term for term in terms if term in text] for key, text in texts.items()
    }
    scores = {
        key: sum(weights[term] * min(3, text.count(term)) for term in matches[key])
        for key, text in texts.items()
    }
    return scores, matches


def _references(record: dict, records: dict[str, dict]) -> dict[str, list[str]]:
    # A present controller-validated field takes precedence, including an empty one.
    source = record.get("references", record["report"])
    return {
        kind: [
            item
            for item in source.get(kind, [])
            if item in records and item != record["id"]
        ]
        for kind in _RELATIONS
    }


def _fair(ids: Sequence[str], records: dict[str, dict]) -> list[str]:
    groups: dict[str, list[str]] = defaultdict(list)
    for key in ids:
        groups[str(records[key].get("task_id", ""))].append(key)
    return [
        group[index]
        for index in range(max(map(len, groups.values()), default=0))
        for group in groups.values()
        if index < len(group)
    ]


def _clip(value: Any, chars: int) -> str:
    text = str(value)
    return text if len(text) <= chars else (text[:chars] + "…" if chars else "")


def _card(record: dict, chars: int) -> dict:
    report = record["report"]
    # References and scope values are retained whole or omitted, never changed into
    # another identifier or another applicability condition by substring clipping.
    body: dict[str, Any] = {
        "status": report.get("status", ""),
        "summary": _clip(report.get("summary", ""), chars),
        "findings": [_clip(item, chars // 2) for item in report.get("findings", [])]
        if chars
        else [],
        "scope": {
            key: value
            for key, value in report.get("scope", {}).items()
            if len(encode({key: value})) <= chars
        },
    }
    for field in ("tags", "evidence_refs", *_RELATIONS):
        body[field] = [
            item for item in report.get(field, []) if len(encode(item)) <= chars
        ]
    receipt = record.get("receipt")
    receipt_evidence = "" if receipt is None else receipt.get("evidence", "")
    keep_receipt_evidence = len(encode(receipt_evidence)) <= chars
    return {
        "id": record["id"],
        "task_id": record.get("task_id"),
        "origin_group_id": record.get("origin_group_id", "group-1"),
        "generation": record.get("generation"),
        "commit": record.get("commit"),
        "report": body,
        "receipt": None
        if receipt is None
        else {
            "valid": receipt.get("valid"),
            "score": receipt.get("score"),
            "commit": receipt.get("commit"),
            "evidence": receipt_evidence if keep_receipt_evidence else "",
            "evidence_omitted": bool(receipt_evidence) and not keep_receipt_evidence,
        },
        "excerpt": True,
        "identity_only": chars == 0,
    }


def _fit_card(record: dict, budget: int) -> dict:
    low, high = 0, max(1, len(encode(record)))
    best = _card(record, 0)
    if byte_size(best) > budget:
        raise ValueError("discovery identity does not fit the context budget")
    while low <= high:
        mid = (low + high) // 2
        candidate = _card(record, mid)
        if byte_size(candidate) <= budget:
            best, low = candidate, mid + 1
        else:
            high = mid - 1
    return best


def _pack(
    records: dict[str, dict],
    pins: list[str],
    ordered: list[str],
    reasons: dict[str, list[str]],
    *,
    limit: int,
    max_bytes: int,
    unread: set[str],
    omitted: dict[str, int],
    metadata: dict,
) -> dict:
    selected = dict.fromkeys(pins)
    budget_omissions = 0

    def result() -> dict:
        return {
            "version": 1,
            "snapshot_reports": len(records),
            **metadata,
            "discoveries": {key: _card(records[key], 0) for key in selected},
            "reasons": {key: reasons[key] for key in selected},
            "pending_unread": len(unread - selected.keys()),
            "omitted": {
                **omitted,
                "budget": budget_omissions,
                "limit": max(
                    0,
                    len(ordered) - len(selected.keys() - set(pins)) - budget_omissions,
                ),
            },
        }

    if byte_size(result()) > max_bytes:
        raise ValueError(
            "pinned discovery identities and context metadata exceed max_bytes; increase the budget"
        )
    for key in ordered:
        if len(selected) - len(pins) >= limit:
            break
        selected[key] = None
        if byte_size(result()) > max_bytes:
            del selected[key]
            budget_omissions += 1
    packet = result()
    # Give every selected identity an opportunity for detail; one large report
    # cannot consume the entire shared-context budget before its peers appear.
    keys = list(selected)
    for index, key in enumerate(keys):
        existing = packet["discoveries"][key]
        extra = max(0, max_bytes - byte_size(packet)) // (len(keys) - index)
        packet["discoveries"][key] = _fit_card(
            records[key], byte_size(existing) + extra
        )
    if byte_size(packet) > max_bytes:
        raise ValueError("context metadata exceeds max_bytes")
    return packet


def build_context(
    catalog: Mapping[str, Any],
    *,
    query: str,
    pinned_ids: Sequence[str] = (),
    acknowledged: Sequence[str] = (),
    exclude_task: str | None = None,
    scope: Mapping[str, str] | None = None,
    limit: int = 12,
    max_bytes: int = DEFAULT_BYTES,
) -> dict:
    """Select task context without mutating the catalog or delivery state.

    Pins are additional to ``limit`` optional cards. ``pending_unread`` counts
    compatible unread notifications not present in this packet. A successful
    receiving turn may acknowledge precisely ``discoveries.keys()``; failure
    must leave them unread. Missing scope is unknown, not a match or a conflict.
    """
    _validate_budget(max_bytes, limit)
    records, wanted = _reports(catalog), _scope(scope)
    pins = list(dict.fromkeys(pinned_ids))
    if any(key not in records for key in pins):
        raise ValueError("unknown pinned discovery ID")
    ack = set(acknowledged)
    scores, matches = _rank(records, query)
    order = {key: index for index, key in enumerate(records)}
    reasons: dict[str, list[str]] = {}
    eligible: list[str] = []
    omitted = {"scope": 0, "excluded_task": 0}
    dependencies = set(pins)
    for record in records.values():
        if record.get("task_id") == exclude_task:
            dependencies.update(_references(record, records)["used_sources"])
    notice_ids = {
        key
        for key, record in records.items()
        if key not in ack
        and dependencies.intersection(
            _references(record, records)["supersedes"]
            + _references(record, records)["contradicts"]
        )
    }
    for key, record in records.items():
        conflict, missing = _scope_status(record, wanted)
        reasons[key] = []
        if key in pins:
            reasons[key].append("pinned")
        elif exclude_task is not None and record.get("task_id") == exclude_task:
            omitted["excluded_task"] += 1
            continue
        elif conflict and key not in notice_ids:
            omitted["scope"] += 1
            continue
        else:
            eligible.append(key)
        if conflict:
            reasons[key].append("scope_conflict")
        elif missing:
            reasons[key].append("scope_unknown")
        elif wanted:
            reasons[key].append("scope_match")
        if scores[key]:
            reasons[key].append("lexical_match")
            reasons[key].extend("term:" + _clip(term, 40) for term in matches[key][:3])
    unread = {key for key in eligible if key not in ack}
    notices = []
    for key in eligible:
        if key in notice_ids:
            notices.append(key)
            reasons[key].append("relationship_notice")
    ranked = _fair(
        sorted(
            (key for key in eligible if scores[key]),
            key=lambda key: (-scores[key], -order[key]),
        ),
        records,
    )
    oldest = _fair([key for key in eligible if key in unread], records)
    notices = _fair(notices, records)
    chosen = list(notices)
    remaining = max(0, limit - len(chosen))
    relevant = [key for key in ranked if key not in chosen]
    unread_remaining = [key for key in oldest if key not in chosen]
    if remaining == 1 and unread_remaining:
        # A single-slot packet must make delivery progress even when an already
        # acknowledged historical match continues to rank highest.
        chosen.append(unread_remaining[0])
    else:
        chosen.extend(relevant[: (remaining + 1) // 2])
    remaining = max(0, limit - len(chosen))
    chosen.extend([key for key in oldest if key not in chosen][:remaining])
    chosen.extend(key for key in ranked if key not in chosen)
    chosen.extend(key for key in oldest if key not in chosen)
    for key in unread:
        reasons[key].append("unread")
    return _pack(
        records,
        pins,
        chosen,
        reasons,
        limit=limit,
        max_bytes=max_bytes,
        unread=unread,
        omitted=omitted,
        metadata=_selection_metadata(query, wanted),
    )


def search_catalog(
    catalog: Mapping[str, Any],
    *,
    query: str = "",
    scope: Mapping[str, str] | None = None,
    task: str | None = None,
    commit: str | None = None,
    require_scope: bool = False,
    limit: int = 12,
    max_bytes: int = DEFAULT_BYTES,
) -> dict:
    """Search words/literal text with exact scope, task and commit filters."""
    _validate_budget(max_bytes, limit)
    records, wanted = _reports(catalog), _scope(scope)
    scores, matches = _rank(records, query)
    order = {key: index for index, key in enumerate(records)}
    reasons: dict[str, list[str]] = {}
    omitted = {"scope": 0, "filters": 0, "query": 0}
    for key, record in records.items():
        conflict, missing = _scope_status(record, wanted)
        if conflict or (require_scope and missing):
            omitted["scope"] += 1
        elif (task is not None and record.get("task_id") != task) or (
            commit is not None and record.get("commit") != commit
        ):
            omitted["filters"] += 1
        elif query.strip() and not scores[key]:
            omitted["query"] += 1
        else:
            reasons[key] = ["lexical_match" if scores[key] else "recent"]
            reasons[key].extend("term:" + _clip(term, 40) for term in matches[key][:3])
            if wanted:
                reasons[key].append("scope_unknown" if missing else "scope_match")
    ranked = sorted(reasons, key=lambda key: (-scores[key], -order[key]))
    return _pack(
        records,
        [],
        ranked,
        reasons,
        limit=limit,
        max_bytes=max_bytes,
        unread=set(),
        omitted=omitted,
        metadata=_selection_metadata(query, wanted),
    )


def get_discovery(
    catalog: Mapping[str, Any], report_id: str, *, max_bytes: int = DEFAULT_BYTES
) -> dict:
    _validate_budget(max_bytes, 0)
    record = _reports(catalog).get(report_id)
    if record is None:
        raise ValueError("unknown discovery ID")
    full = {"version": 1, "discovery": record, "excerpt": False}
    if byte_size(full) <= max_bytes:
        return full
    result = {
        "version": 1,
        "discovery": _card(record, 0),
        "excerpt": True,
        "read": {"report_id": report_id, "offset": 0, "offset_unit": "characters"},
    }
    room = max_bytes - byte_size(result) + byte_size(result["discovery"])
    result["discovery"] = _fit_card(record, room)
    return result


def read_discovery(
    catalog: Mapping[str, Any],
    report_id: str,
    *,
    offset: int = 0,
    length: int = 4096,
    max_bytes: int = DEFAULT_BYTES,
) -> dict:
    """Page through canonical JSON text using Unicode character offsets."""
    _validate_budget(max_bytes, 0)
    if offset < 0 or length <= 0:
        raise ValueError("offset must be nonnegative and length must be positive")
    record = _reports(catalog).get(report_id)
    if record is None:
        raise ValueError("unknown discovery ID")
    source = encode(record)
    if offset > len(source):
        raise ValueError("offset is beyond the discovery text")

    def page(count: int) -> dict:
        end = offset + count
        return {
            "version": 1,
            "report_id": report_id,
            "offset": offset,
            "offset_unit": "characters",
            "total_length": len(source),
            "next_offset": end if end < len(source) else None,
            "text": source[offset:end],
        }

    low, high, best = 0, min(length, len(source) - offset), page(0)
    if byte_size(best) > max_bytes:
        raise ValueError("discovery identity and page metadata exceed max_bytes")
    while low <= high:
        mid = (low + high) // 2
        candidate = page(mid)
        if byte_size(candidate) <= max_bytes:
            best, low = candidate, mid + 1
        else:
            high = mid - 1
    if not best["text"] and offset < len(source):
        raise ValueError("max_bytes leaves no room for page text")
    return best


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise ValueError(message)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _Parser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_BYTES)
    commands = parser.add_subparsers(dest="command", required=True)
    search = commands.add_parser("search")
    search.add_argument("--query", default="")
    search.add_argument("--scope", action="append", default=[])
    search.add_argument("--task")
    search.add_argument("--commit")
    search.add_argument("--require-scope", action="store_true")
    search.add_argument("--limit", type=int, default=12)
    get = commands.add_parser("get")
    get.add_argument("report_id")
    read = commands.add_parser("read")
    read.add_argument("report_id")
    read.add_argument("--offset", type=int, default=0)
    read.add_argument("--length", type=int, default=4096)
    dashboard = commands.add_parser("dashboard", help="Read the optional global digest")
    dashboard.add_argument("--offset", type=int, default=0)
    error_budget = DEFAULT_BYTES
    try:
        args = parser.parse_args(argv)
        _validate_budget(args.max_bytes, 0)
        error_budget = args.max_bytes
        path = Path(args.catalog)
        if args.command == "dashboard":
            path = path.with_name(GLOBAL_DIGEST)
            if not path.is_file():
                raise ValueError("global dashboard unavailable for this run")
        catalog = json.loads(path.read_text(encoding="utf-8"))
        budget = args.max_bytes
        if args.command == "dashboard":
            result = digest_page(catalog, args.offset, max_bytes=budget)
        elif args.command == "search":
            scope = {}
            for item in args.scope:
                key, separator, value = item.partition("=")
                if not separator or not key or key in scope:
                    raise ValueError("each --scope must be a distinct key=value")
                scope[key] = value
            result = search_catalog(
                catalog,
                query=args.query,
                scope=scope,
                task=args.task,
                commit=args.commit,
                require_scope=args.require_scope,
                limit=args.limit,
                max_bytes=budget,
            )
        elif args.command == "get":
            result = get_discovery(catalog, args.report_id, max_bytes=budget)
        else:
            result = read_discovery(
                catalog,
                args.report_id,
                offset=args.offset,
                length=args.length,
                max_bytes=budget,
            )
    except (OSError, ValueError, TypeError, KeyError) as why:
        # Parse errors can precede the Namespace containing --max-bytes. Keep
        # them within the smallest supported wire cap as well.
        error_budget = min(error_budget, 256)
        message = _clip(str(why), 160)
        while byte_size({"error": message}) + 1 > error_budget:
            message = message[:-1]
        print(encode({"error": message}))
        return 2
    print(encode(result), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
