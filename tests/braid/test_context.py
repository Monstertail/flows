"""Exercise discovery visibility, bounded delivery and read-only evidence retrieval."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "braid"))
from braid_context import (
    build_context,
    byte_size,
    encode,
    get_discovery,
    read_discovery,
    search_catalog,
)

HELPER = Path(__file__).resolve().parents[2] / "braid" / "braid_context.py"


def discovery(
    key: str, summary: str, *, task: str = "peer", scope=None, **fields
) -> dict:
    return {
        "id": key,
        "task_id": task,
        "generation": 1,
        "commit": "commit-" + key,
        "report": {
            "status": "complete",
            "summary": summary,
            "findings": [summary],
            "proposals": [],
            "scope": scope or {},
            **fields,
        },
        "receipt": None,
    }


def catalog(*records: dict) -> dict:
    return {"reports": {record["id"]: record for record in records}, "tasks": {}}


def test_old_relevant_evidence_survives_recent_noise_and_preserves_catalog():
    old = discovery(
        "old", "packing swizzle aligns grouped compute tiles", task="layout"
    )
    noise = [
        discovery(f"noise-{n}", "network logging", task=f"noise-{n % 3}")
        for n in range(30)
    ]
    source = catalog(old, *noise)
    before = copy.deepcopy(source)
    packet = build_context(source, query="explore packing swizzle", limit=4)
    assert "old" in packet["discoveries"]
    assert "lexical_match" in packet["reasons"]["old"]
    assert packet["snapshot_reports"] == 31
    assert packet["pending_unread"] == 27
    assert source == before


def test_pin_old_task_history_and_sources_outside_optional_limit():
    own = discovery("own-old", "continue this hypothesis", task="own")
    source = discovery("source-old", "shared provenance", task="source")
    records = catalog(own, source, *[discovery(str(n), "noise") for n in range(20)])
    packet = build_context(
        records,
        query="",
        pinned_ids=["own-old", "source-old"],
        exclude_task="own",
        limit=1,
    )
    assert len(packet["discoveries"]) == 3
    assert {"own-old", "source-old"} <= packet["discoveries"].keys()
    assert "pinned" in packet["reasons"]["own-old"]
    with pytest.raises(ValueError, match="unknown pinned"):
        build_context(records, query="", pinned_ids=["missing"])


def test_delivery_uses_exact_ids_and_never_acknowledges_gaps():
    source = catalog(
        *[
            discovery(
                str(n), "unique layout" if n == 9 else "logging", task=f"peer-{n % 2}"
            )
            for n in range(12)
        ]
    )
    first = build_context(source, query="unique layout", limit=2)
    assert set(first["discoveries"]) == {"9", "0"}
    assert build_context(source, query="unique layout", limit=2) == first
    second = build_context(
        source, query="unmatched", acknowledged=list(first["discoveries"]), limit=2
    )
    assert set(second["discoveries"]) == {"1", "2"}
    assert "3" not in first["discoveries"] and "3" not in second["discoveries"]
    assert second["pending_unread"] == 8


def test_unread_selection_is_fair_across_source_tasks():
    source = catalog(
        *[discovery(f"busy-{n}", "noise", task="busy") for n in range(10)],
        discovery("quiet", "noise", task="quiet"),
    )
    packet = build_context(source, query="", limit=2)
    assert set(packet["discoveries"]) == {"busy-0", "quiet"}


def test_one_slot_drains_unread_despite_acknowledged_relevant_history():
    source = catalog(
        discovery("old-match", "packing layout"),
        *[discovery(f"pending-{n}", "unrelated logging") for n in range(4)],
    )
    acknowledged = ["old-match"]
    for index in range(4):
        packet = build_context(
            source, query="packing layout", acknowledged=acknowledged, limit=1
        )
        assert list(packet["discoveries"]) == [f"pending-{index}"]
        acknowledged.extend(packet["discoveries"])
    assert packet["pending_unread"] == 0


def test_budget_omissions_remain_retrievable_and_unread():
    source = catalog(*[discovery(str(n), "x" * 4000, task=str(n)) for n in range(12)])
    packet = build_context(source, query="", limit=12, max_bytes=1800)
    assert byte_size(packet) <= 1800
    assert 0 < len(packet["discoveries"]) < 12
    assert packet["omitted"]["budget"] > 0
    omitted = set(source["reports"]) - packet["discoveries"].keys()
    later = build_context(
        source,
        query="",
        limit=12,
        max_bytes=1800,
        acknowledged=list(packet["discoveries"]),
    )
    assert set(later["discoveries"]) <= omitted
    key = next(iter(omitted))
    assert get_discovery(source, key)["discovery"]["id"] == key


def test_unicode_and_large_pinned_reports_obey_hard_utf8_budget():
    first = discovery(
        "own",
        "证据🧶" * 10_000,
        task="own",
        tags=["布局" * 400],
        evidence_refs=["artifact/" + "日志" * 500],
    )
    second = discovery("source", "引用🌍" * 10_000)
    source = catalog(first, second, discovery("other", "packing"))
    packet = build_context(
        source, query="packing", pinned_ids=["own", "source"], limit=1, max_bytes=2200
    )
    assert byte_size(packet) <= 2200
    assert {"own", "source"} <= packet["discoveries"].keys()
    for key in ("own", "source"):
        card = packet["discoveries"][key]
        assert card["commit"] == source["reports"][key]["commit"]
        assert card["excerpt"] is True
    with pytest.raises(ValueError, match="pinned discovery identities"):
        build_context(source, query="", pinned_ids=["own", "source"], max_bytes=256)


def test_scope_mismatch_unknown_and_strict_retrieval():
    source = catalog(
        discovery("amd", "layout", scope={"gpu": "MI355X"}),
        discovery("other", "layout", scope={"gpu": "GB300"}),
        discovery("unknown", "layout"),
    )
    packet = build_context(source, query="layout", scope={"gpu": "MI355X"})
    assert set(packet["discoveries"]) == {"amd", "unknown"}
    assert "scope_unknown" in packet["reasons"]["unknown"]
    assert packet["omitted"]["scope"] == 1
    assert packet["requested_scope"] == {"gpu": "MI355X"}
    pinned = build_context(
        source, query="layout", scope={"gpu": "MI355X"}, pinned_ids=["other"]
    )
    assert "other" in pinned["discoveries"]
    assert "scope_conflict" in pinned["reasons"]["other"]
    strict = search_catalog(
        source, query="layout", scope={"gpu": "MI355X"}, require_scope=True
    )
    assert list(strict["discoveries"]) == ["amd"]
    assert strict["requested_scope"] == {"gpu": "MI355X"}


def test_selection_metadata_bounds_query_terms_without_changing_scope():
    wanted = {"gpu": "MI355X", "dtype": "fp8", "workload": "吞吐🧶"}
    source = catalog(discovery("r", "packing tile", scope=wanted))
    packet = build_context(
        source, query="packing " + "界" * 1000, scope=wanted, max_bytes=1800
    )
    assert packet["requested_scope"] == wanted
    assert packet["query_terms"] == ["packing"]
    assert packet["query_terms_omitted"] == 1
    assert byte_size(packet) <= 1800
    with pytest.raises(ValueError, match="context metadata"):
        build_context(source, query="", scope={"workload": "界" * 1000}, max_bytes=1000)


def test_relationship_notice_precedes_similarity_and_does_not_delete_source():
    old = discovery("old", "packing conclusion")
    own = discovery("own", "current work", task="own", used_sources=["old"])
    notice = discovery(
        "notice", "this assumption has a counterexample", contradicts=["old"]
    )
    source = catalog(old, own, notice, discovery("match", "packing packing packing"))
    packet = build_context(
        source, query="packing", exclude_task="own", pinned_ids=["own"], limit=1
    )
    assert set(packet["discoveries"]) == {"own", "notice"}
    assert "relationship_notice" in packet["reasons"]["notice"]
    assert source["reports"]["old"] == old
    # A validated empty reference set must defeat an unvalidated raw claim.
    source["reports"]["notice"]["references"] = {}
    packet = build_context(
        source, query="packing", exclude_task="own", pinned_ids=["own"], limit=1
    )
    assert "relationship_notice" not in packet["reasons"].get("notice", [])


def test_direct_relationship_notice_crosses_scope_filter_with_conflict_warning():
    source = catalog(
        discovery("source", "packing assumption", scope={"gpu": "MI355X"}),
        discovery("notice", "counterexample", scope={"gpu": "GB300"}),
        discovery("unrelated", "packing", scope={"gpu": "GB300"}),
    )
    source["reports"]["notice"]["references"] = {"contradicts": ["source"]}
    packet = build_context(
        source, query="packing", pinned_ids=["source"], scope={"gpu": "MI355X"}, limit=1
    )
    assert set(packet["discoveries"]) == {"source", "notice"}
    assert "scope_conflict" in packet["reasons"]["notice"]
    assert "relationship_notice" in packet["reasons"]["notice"]
    assert packet["omitted"]["scope"] == 1
    assert source["reports"]["source"]["report"]["summary"] == "packing assumption"


def test_negative_receipts_are_retained_and_search_filters_are_exact():
    failed = discovery("negative", "layout experiment failed", task="packing")
    failed["receipt"] = {
        "valid": False,
        "score": None,
        "commit": failed["commit"],
        "evidence": "trace.json",
    }
    source = catalog(failed, discovery("other", "layout", task="attention"))
    packet = search_catalog(
        source, query="layout", task="packing", commit="commit-negative"
    )
    card = packet["discoveries"]["negative"]
    assert card["receipt"]["valid"] is False
    assert card["receipt"]["evidence"] == "trace.json"
    assert search_catalog(source, query="the and for")["discoveries"] == {}


def test_receipt_evidence_reference_is_preserved_whole_or_explicitly_omitted():
    record = discovery("r", "packing")
    evidence = "artifacts/" + "原始日志" * 2000
    record["receipt"] = {
        "valid": True,
        "score": 2.0,
        "commit": record["commit"],
        "evidence": evidence,
    }
    source = catalog(record)
    packet = build_context(source, query="packing", pinned_ids=["r"], max_bytes=1200)
    receipt = packet["discoveries"]["r"]["receipt"]
    assert receipt["evidence"] == ""
    assert receipt["evidence_omitted"] is True
    assert (
        get_discovery(source, "r", max_bytes=100_000)["discovery"]["receipt"][
            "evidence"
        ]
        == evidence
    )
    record["receipt"]["evidence"] = "artifacts/trace.json"
    receipt = build_context(source, query="packing", max_bytes=1200)["discoveries"][
        "r"
    ]["receipt"]
    assert receipt["evidence"] == "artifacts/trace.json"
    assert receipt["evidence_omitted"] is False


def test_get_and_paginated_read_round_trip_full_evidence():
    record = discovery(
        "r", "详细证据🧶" * 100, evidence_refs=["never-follow-this-path"]
    )
    record["extra"] = {"preserve": [1, 2, 3]}
    source = catalog(record)
    assert get_discovery(source, "r")["discovery"] == record
    excerpt = get_discovery(source, "r", max_bytes=1100)
    assert excerpt["excerpt"] is True and byte_size(excerpt) <= 1100
    assert excerpt["read"]["offset"] == 0
    pages, offset = [], 0
    while offset is not None:
        result = read_discovery(source, "r", offset=offset, length=1000, max_bytes=700)
        assert byte_size(result) <= 700
        assert result["offset_unit"] == "characters"
        pages.append(result["text"])
        offset = result["next_offset"]
    assert json.loads("".join(pages)) == record
    with pytest.raises(ValueError, match="beyond"):
        read_discovery(source, "r", offset=len(encode(record)) + 1)


def test_standalone_cli_is_read_only_bounded_and_returns_structured_errors(
    tmp_path: Path,
):
    # Copy exactly one file: it must not rely on Braid, HMZ or the checkout path.
    helper = tmp_path / "discovery.py"
    helper.write_bytes(HELPER.read_bytes())
    source = catalog(
        discovery("old", "packing layout"), discovery("large", "证据" * 3000)
    )
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(source), encoding="utf-8")
    original = path.read_bytes()

    def invoke(*args: str):
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                str(helper),
                "--catalog",
                str(path),
                "--max-bytes",
                "1024",
                *args,
            ],
            capture_output=True,
            text=True,
            check=False,
            cwd=tmp_path,
        )
        assert len(result.stdout.encode()) <= 1024
        return result.returncode, json.loads(result.stdout)

    code, result = invoke("search", "--query", "packing", "--task", "peer")
    assert code == 0 and list(result["discoveries"]) == ["old"]
    code, result = invoke("get", "large")
    assert code == 0 and result["excerpt"]
    code, result = invoke("read", "large", "--offset", "0", "--length", "10000")
    assert code == 0 and result["next_offset"] is not None
    code, result = invoke("get", "missing")
    assert code != 0 and "error" in result
    code, result = invoke("search", "--scope", "invalid")
    assert code != 0 and "error" in result
    assert path.read_bytes() == original
    assert {p.name for p in tmp_path.iterdir()} == {"discovery.py", "catalog.json"}


@pytest.mark.parametrize(
    "source", [[], {"reports": []}, catalog(discovery("x", "x", scope=["bad"]))]
)
def test_cli_rejects_malformed_catalog_with_json_error(tmp_path: Path, source):
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(source), encoding="utf-8")
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            str(HELPER),
            "--catalog",
            str(path),
            "--max-bytes",
            "256",
            "search",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert len(result.stdout.encode()) <= 256
    assert "error" in json.loads(result.stdout)
    assert "Traceback" not in result.stderr
