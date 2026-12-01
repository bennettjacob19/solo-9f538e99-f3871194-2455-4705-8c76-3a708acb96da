"""Tests for the two-link in-flight release cache planning feature."""

import pytest

from mptcp_drill.core import (
    MAX_CACHE_LIMIT,
    Attempt,
    DrillError,
    DrillSession,
    DrillStore,
)


def make_session(payload=b"k" * 2400, cap=8, piece_size=100):
    return DrillSession("plan.bin", payload, cache_cap=cap, piece_size=piece_size)


def seed_inflight(session, link, seqs):
    for seq in seqs:
        session.links[link].inflight.append(
            Attempt(seq=seq, link=link, number=1)
        )


def seed_cache(session, seqs):
    """Move the receiver into a state where ``seqs`` are already cached."""
    for seq in sorted(seqs):
        assert seq > session.rcv_next
        session.cache[seq] = session.pieces[seq].data


def fifo_is_valid(plan, qa, qb):
    pos = {"A": 0, "B": 0}
    src = {"A": list(qa), "B": list(qb)}
    for step in plan["arrival_order"]:
        assert src[step["link"]][pos[step["link"]]] == step["seq"]
        pos[step["link"]] += 1
    return pos["A"] == len(qa) and pos["B"] == len(qb)


def replay(session, plan):
    for step in plan["arrival_order"]:
        session.arrive(step["link"], step["seq"])


# ------------------------------------------------------------- plan basics
def test_plan_requires_both_links_up():
    s = make_session()
    seed_inflight(s, "A", [0, 1])
    s.set_link("B", False)
    with pytest.raises(DrillError, match="双路都在线"):
        s.plan_inflight_release()


def test_plan_requires_some_inflight():
    s = make_session()
    with pytest.raises(DrillError, match="在途队列都为空"):
        s.plan_inflight_release()


def test_plan_is_read_only_and_arrivals_keep_working():
    s = make_session()
    seed_inflight(s, "A", [1, 2])
    seed_inflight(s, "B", [0])
    before = s.snapshot()
    s.plan_inflight_release()
    after = s.snapshot()
    assert after == before, "planning must not mutate any drill state"

    # Arrivals during/after planning follow the normal receiver rules.
    s.arrive("A", 1)
    snap = s.arrive("B", 0)
    assert snap["ack"]["data_ack_pieces"] == 2
    assert snap["receiver"]["cache_count"] == 0


def test_plan_simple_two_link_gap():
    s = make_session()
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    assert plan["required_cap"] == 1
    assert plan["peak_cache_count"] == 1
    assert plan["initial_cache_count"] == 0
    assert fifo_is_valid(plan, [1], [0])
    basis = plan["basis"]
    assert basis["round_no"] == 1
    assert basis["links_up"] == {"A": True, "B": True}
    assert basis["inflight_seqs"] == {"A": [1], "B": [0]}
    assert basis["data_ack_pieces"] == 0

    # The advertised order must drain everything without a single refusal.
    s.cache_cap = plan["required_cap"]
    before = s.cache_rejected
    replay(s, plan)
    assert s.cache_rejected == before
    assert s.rcv_next == 2
    assert s.snapshot()["receiver"]["cache_count"] == 0


def test_plan_finds_early_gap_worst_case():
    # Regression for the greedy full-stall mistake: delivering B's #0 early
    # moves the gap to #1, after which B's #2/#3 both pile into the cache.
    s = make_session()
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0, 2, 3])
    plan = s.plan_inflight_release()
    assert plan["required_cap"] == 2
    assert fifo_is_valid(plan, [1], [0, 2, 3])

    # Cap one below the minimum must refuse at least one fragment when the
    # worst-case order is replayed.
    s.cache_cap = plan["required_cap"] - 1
    replay(s, plan)
    assert s.cache_rejected >= 1


def test_plan_advertised_order_reaches_the_peak():
    s = make_session()
    seed_inflight(s, "A", [1, 4])
    seed_inflight(s, "B", [0, 2, 3])
    plan = s.plan_inflight_release()
    s.cache_cap = plan["required_cap"]
    peak_seen = 0
    for step in plan["arrival_order"]:
        s.arrive(step["link"], step["seq"])
        peak_seen = max(peak_seen, s.snapshot()["receiver"]["cache_count"])
    assert peak_seen == plan["peak_cache_count"] == plan["required_cap"]
    assert s.cache_rejected == 0
    assert s.rcv_next == 5


def test_plan_counts_existing_cache_in_the_cap():
    s = make_session()
    seed_cache(s, [1, 2])  # gap at #0, two fragments already buffered
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    assert plan["initial_cache_count"] == 2
    assert plan["required_cap"] == 2
    s.cache_cap = plan["required_cap"]
    replay(s, plan)
    assert s.cache_rejected == 0
    assert s.rcv_next == 3


def test_plan_with_gap_fragment_missing_from_queues():
    # #0 never made it onto either queue: nothing can advance rcv_next, so
    # every unseen higher fragment contributes to the unavoidable peak.
    s = make_session()
    seed_inflight(s, "A", [1, 2])
    seed_inflight(s, "B", [3])
    plan = s.plan_inflight_release()
    assert plan["required_cap"] == 3
    s.cache_cap = plan["required_cap"]
    replay(s, plan)
    assert s.cache_rejected == 0
    assert s.rcv_next == 0
    assert s.snapshot()["receiver"]["cache_count"] == 3


def test_plan_handles_duplicate_across_links():
    s = make_session()
    seed_inflight(s, "A", [0, 1])
    seed_inflight(s, "B", [0, 1])
    plan = s.plan_inflight_release()
    # Both queues are already in FIFO order: no interleaving can build cache
    # pressure, so even a zero-cap cache survives the whole drain.
    assert plan["required_cap"] == 0
    effects = [step["effect"] for step in plan["steps"]]
    assert "duplicate" in effects
    s.cache_cap = plan["required_cap"]
    replay(s, plan)
    assert s.cache_rejected == 0
    assert s.duplicates_ignored == 2
    assert s.rcv_next == 2


# ------------------------------------------------------------- apply guards
def test_apply_plan_sets_cap_and_logs():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0, 2, 3])
    plan = s.plan_inflight_release()
    assert plan["required_cap"] == 2
    snap = s.apply_release_plan(plan)
    assert snap["session"]["cache_cap"] == 2
    assert any("套用双路在途核算" in ev["message"] for ev in snap["events"])


def test_apply_rejects_changed_inflight_queue():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    s.dispatch("A", 2)  # queue changed after planning
    with pytest.raises(DrillError, match="在途队列"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_apply_rejects_changed_data_ack_progress():
    s = make_session(cap=8)
    s.dispatch("B", 0)
    seed_inflight(s, "A", [1, 2])
    plan = s.plan_inflight_release()
    s.arrive("B", 0)  # data ACK advanced after planning
    with pytest.raises(DrillError, match="数据级确认进度"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_apply_rejects_changed_cached_fragments():
    s = make_session(cap=8)
    s.dispatch("A", 1)
    s.arrive("A", 1)  # cached #1
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    s.dispatch("B", 2)
    s.arrive("B", 2)  # cache set changed after planning
    with pytest.raises(DrillError, match="已缓存片段"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_apply_rejects_link_taken_down():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    s.set_link("A", False)
    with pytest.raises(DrillError, match="链路 A 当前已断开"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_apply_rejects_round_mismatch_via_store():
    store = DrillStore()
    first = store.create("a.bin", b"x" * 500, cache_cap=8, piece_size=100)
    seed_inflight(first, "A", [1])
    seed_inflight(first, "B", [0])
    plan = first.plan_inflight_release()

    second = store.create("b.bin", b"y" * 500, cache_cap=8, piece_size=100)
    assert second.round_no == 2
    with pytest.raises(DrillError, match="轮次不一致"):
        second.apply_release_plan(plan)
    assert second.cache_cap == 8


def test_apply_rejects_out_of_range_result():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    plan = s.plan_inflight_release()
    plan["required_cap"] = MAX_CACHE_LIMIT + 1
    with pytest.raises(DrillError, match="超出允许范围"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_apply_rejects_junk_result_and_missing_basis():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    plan = s.plan_inflight_release()
    plan["required_cap"] = "two"
    with pytest.raises(DrillError, match="非负整数"):
        s.apply_release_plan(plan)

    plan2 = s.plan_inflight_release()
    plan2["basis"] = {}
    with pytest.raises(DrillError):
        s.apply_release_plan(plan2)
    assert s.cache_cap == 8


def test_apply_never_raises_500_on_malformed_payloads():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    tampered = [
        {"required_cap": 1, "basis": {"inflight_seqs": "junk"}},
        {"required_cap": 1, "basis": {"cache_seqs": {1: 2}}},
        {"required_cap": 1, "basis": {"links_up": ["nope"]}},
        {"required_cap": 1, "basis": None},
        {"required_cap": True},
        "not-even-a-dict",
        None,
    ]
    for payload in tampered:
        with pytest.raises(DrillError) as exc:
            s.apply_release_plan(payload)
        assert exc.value.status in (400, 409)
    assert s.cache_cap == 8


def test_apply_rejects_when_live_recompute_differs():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    plan = s.plan_inflight_release()
    plan["required_cap"] = 7  # tampered value; live recompute disagrees
    with pytest.raises(DrillError, match="重新核算"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 8


def test_replan_after_change_succeeds_and_applies():
    s = make_session(cap=8)
    seed_inflight(s, "A", [1])
    seed_inflight(s, "B", [0])
    stale = s.plan_inflight_release()
    s.dispatch("B", 2)
    with pytest.raises(DrillError):
        s.apply_release_plan(stale)

    fresh = s.plan_inflight_release()
    snap = s.apply_release_plan(fresh)
    assert snap["session"]["cache_cap"] == fresh["required_cap"]


def test_snapshot_exposes_round_number():
    store = DrillStore()
    s = store.create("r.bin", b"z" * 300, cache_cap=4, piece_size=100)
    assert s.snapshot()["session"]["round_no"] == 1
    store.create("r.bin", b"z" * 300, cache_cap=4, piece_size=100)
    assert store.require().snapshot()["session"]["round_no"] == 2


def test_plan_on_large_queues_does_not_blow_the_stack():
    # 512 pieces split across two links: deep recursion must stay safe.
    s = DrillSession("big.bin", b"q" * 51200, cache_cap=256, piece_size=100)
    for seq in range(0, 512, 2):
        seed_inflight(s, "A", [seq])
    for seq in range(1, 512, 2):
        seed_inflight(s, "B", [seq])
    plan = s.plan_inflight_release()
    assert len(plan["arrival_order"]) == 512
    assert 0 <= plan["required_cap"] <= MAX_CACHE_LIMIT


def test_apply_rejects_required_cap_above_max_from_large_session():
    # 300 fragments queued while #0 is missing: the honest minimum exceeds
    # the configurable maximum, so applying must be refused with a reason.
    s = DrillSession("huge.bin", b"q" * 30000, cache_cap=256, piece_size=100)
    for seq in range(1, 300):
        seed_inflight(s, "A" if seq % 2 else "B", [seq])
    plan = s.plan_inflight_release()
    assert plan["required_cap"] > MAX_CACHE_LIMIT
    with pytest.raises(DrillError, match="超出允许范围"):
        s.apply_release_plan(plan)
    assert s.cache_cap == 256
