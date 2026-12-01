import hashlib

import pytest

from mptcp_drill.core import DEFAULT_PIECE_SIZE, DrillError, DrillSession


def make_session(payload: bytes, cap: int = 8, piece_size: int = DEFAULT_PIECE_SIZE):
    return DrillSession("sample.bin", payload, cache_cap=cap, piece_size=piece_size)


def send_and_arrive(session, link, *seqs):
    for seq in seqs:
        session.dispatch(link, seq)
        session.arrive(link, seq)


def test_data_ack_only_covers_contiguous_bytes():
    payload = bytes(range(256)) * 40  # 10 KiB
    s = make_session(payload, cap=8, piece_size=1024)  # 10 pieces
    s.dispatch("A", 0)
    s.dispatch("A", 2)
    s.dispatch("B", 1)

    s.arrive("A", 0)
    assert s.snapshot()["ack"]["data_ack_bytes"] == 1024
    s.arrive("A", 2)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_bytes"] == 1024, "gap at #1 must block data ACK"
    assert snap["receiver"]["cache_seqs"] == [2]
    assert s.pieces[2].subflow_acks == 1

    s.arrive("B", 1)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_bytes"] == 3 * 1024
    assert snap["receiver"]["cache_count"] == 0
    # Fragments 3..9 were never sent, so the sender retains only what it sent.
    assert snap["sender"]["retained_seqs"] == []


def test_subflow_ack_does_not_release_retained_fragment():
    payload = b"x" * 4096
    s = make_session(payload, piece_size=1024)
    for seq in (0, 1, 2, 3):
        s.dispatch("A", seq)
    s.arrive("A", 3)
    snap = s.snapshot()
    assert s.pieces[3].subflow_acks == 1
    assert 3 in snap["sender"]["retained_seqs"], "subflow ACK must not release"
    assert snap["sender"]["retained_subflow_acked_seqs"] == [3]
    assert snap["ack"]["data_ack_bytes"] == 0


def test_full_cache_still_accepts_gap_filling_fragment():
    payload = b"y" * (6 * 100)
    s = make_session(payload, cap=2, piece_size=100)  # 6 pieces
    # Missing #0, cache capacity 2 -> send 2,3.
    for seq in (2, 3):
        s.dispatch("A", seq)
        s.arrive("A", seq)
    snap = s.snapshot()
    assert snap["receiver"]["cache_count"] == 2
    assert snap["receiver"]["cache_seqs"] == [2, 3]

    # #4 does not fill the gap while cache is full -> rejected.
    s.dispatch("B", 4)
    s.arrive("B", 4)
    snap = s.snapshot()
    assert snap["receiver"]["cache_count"] == 2
    assert snap["receiver"]["cache_rejected"] == 1
    assert s.pieces[4].subflow_acks == 1  # still a subflow ACK
    assert 4 in snap["sender"]["retained_seqs"]

    # #0 fills the hole: accepted despite the full cache, then #1 drains the
    # buffered #2 and #3 in one data-level ACK step.
    s.dispatch("B", 0)
    s.arrive("B", 0)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 1
    assert snap["receiver"]["cache_count"] == 2, "#2 and #3 still wait for #1"
    s.dispatch("B", 1)
    s.arrive("B", 1)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 4
    assert snap["ack"]["data_ack_bytes"] == 400
    assert snap["receiver"]["cache_count"] == 0
    assert snap["sender"]["released_count"] == 4


def test_cache_full_rejects_non_gap_and_recovers_after_drain():
    payload = b"z" * 500
    s = make_session(payload, cap=1, piece_size=100)
    s.dispatch("A", 1)
    s.arrive("A", 1)
    s.dispatch("A", 2)
    s.arrive("A", 2)
    assert s.snapshot()["receiver"]["cache_count"] == 1
    assert s.snapshot()["receiver"]["cache_rejected"] == 1

    s.dispatch("B", 0)
    s.arrive("B", 0)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 2
    # #2 was rejected, so it is still not delivered.
    assert snap["ack"]["data_ack_bytes"] == 200
    # The cache drained; #2 can now be resent.
    s.dispatch("A", 2)
    s.arrive("A", 2)
    assert s.snapshot()["ack"]["data_ack_pieces"] == 3


def test_disconnect_retransmits_only_unacknowledged_fragments():
    payload = b"q" * 800
    s = make_session(payload, cap=4, piece_size=100)  # 8 pieces
    for seq in range(4):
        s.dispatch("A", seq)
    s.arrive("A", 0)
    s.arrive("A", 1)
    # #2 and #3 are still in flight on A; cut A.
    s.set_link("A", False)
    snap = s.snapshot()
    assert snap["ack"]["links"]["A"]["up"] is False
    assert snap["ack"]["links"]["A"]["inflight_count"] == 2
    assert snap["ack"]["data_ack_pieces"] == 2

    with pytest.raises(DrillError):
        s.retransmit("A")

    s.retransmit("B")  # everything not data-ACKed: 2..7 (2,3 already pending on A)
    snap = s.snapshot()
    assert snap["ack"]["links"]["B"]["inflight_seqs"] == [2, 3, 4, 5, 6, 7]
    # Sender keeps everything until DATA_ACK covers it.
    assert snap["sender"]["retained_seqs"] == [2, 3, 4, 5, 6, 7]

    for seq in (2, 3, 4, 5, 6, 7):
        s.arrive("B", seq)
    assert s.complete
    assert s.download_bytes() == payload


def test_late_fragments_from_cut_link_do_not_double_deliver():
    payload = b"r" * 900
    s = make_session(payload, cap=8, piece_size=100)  # 9 pieces
    for seq in range(5):
        s.dispatch("A", seq)
    s.arrive("A", 0)
    s.arrive("A", 2)
    s.set_link("A", False)

    # Retransmission over B fills the gap and gets ahead; A's late copies
    # then arrive and must be ignored at the data layer.
    s.retransmit("B")
    for seq in (1, 3, 4):
        s.arrive("B", seq)
    before = s.snapshot()
    assert before["ack"]["data_ack_pieces"] == 5
    arrivals_before = before["receiver"]["arrivals"]

    s.release_inflight("A")
    after = s.snapshot()
    assert after["ack"]["data_ack_pieces"] == 5, "late duplicates must not re-deliver"
    assert after["receiver"]["duplicates_ignored"] == 3
    assert after["ack"]["links"]["A"]["inflight_count"] == 0
    assert after["receiver"]["arrivals"] == arrivals_before + 3
    assert after["ack"]["data_ack_bytes"] == 500
    assert len(s.chunks) == 5
    assert b"".join(s.chunks) == payload[:500]

    for seq in (5, 6, 7, 8):
        s.arrive("B", seq)
    assert s.download_bytes() == payload


def test_late_fragment_fills_missing_gap_and_deduplicates_completed():
    payload = b"s" * 600
    s = make_session(payload, cap=4, piece_size=100)  # 6 pieces
    for seq in (0, 1, 2, 3, 4, 5):
        s.dispatch("A", seq)
    s.arrive("A", 0)
    s.arrive("A", 1)
    s.arrive("A", 3)
    s.dispatch("B", 2)
    s.arrive("B", 2)  # data ACK now 400, A's #2 and #3 still in flight
    s.set_link("A", False)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_bytes"] == 400
    assert snap["receiver"]["cache_count"] == 0

    # A #2 is a late duplicate (B already delivered it); A #3 is new; A #4/#5
    # were still in flight and arrive late in order.
    s.release_inflight("A")
    snap = s.snapshot()
    assert snap["receiver"]["duplicates_ignored"] == 1
    assert snap["ack"]["data_ack_pieces"] == 6
    assert snap["session"]["complete"] is True
    assert snap["sender"]["retained_count"] == 0
    assert s.download_bytes() == payload


def test_full_cache_plus_disconnect_self_test_scenario():
    """The self-test requested by the brief: full cache, cut a link, finish."""
    payload = hashlib.sha256(b"seed").digest() * 300  # 9600 bytes
    s = make_session(payload, cap=2, piece_size=600)  # 16 pieces
    total = s.piece_count

    # 1) Tunnel #1 illegally overtakes: send 2,3 while 0,1 are missing.
    for seq in (2, 3):
        s.dispatch("A", seq)
        s.arrive("A", seq)
    assert s.snapshot()["receiver"]["cache_count"] == 2

    # 2) #4 is refused because the cache is full and does not fill the gap.
    s.dispatch("B", 4)
    s.arrive("B", 4)
    assert s.snapshot()["receiver"]["cache_rejected"] == 1

    # 3) #0 arrives on the other path and exactly fills the gap: must be accepted
    #    even though the cache is full; the still-missing #1 keeps #2/#3 cached.
    s.dispatch("B", 0)
    s.arrive("B", 0)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 1
    assert snap["receiver"]["cache_count"] == 2

    # 3b) #1 arrives: drains the buffered #2/#3 in one data-level ACK step.
    s.dispatch("B", 1)
    s.arrive("B", 1)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 4  # 0,1,2,3
    assert snap["receiver"]["cache_count"] == 0
    assert snap["sender"]["released_count"] == 4

    # 4) Queue the rest of the pieces on link A and cut it mid-flight.
    for seq in range(4, total):
        s.dispatch("A", seq)
    s.set_link("A", False)
    snap = s.snapshot()
    assert snap["ack"]["links"]["A"]["inflight_count"] == total - 4

    # 5) The remaining path re-sends only what DATA_ACK does not cover.
    s.retransmit("B")
    snap = s.snapshot()
    assert snap["ack"]["links"]["B"]["inflight_count"] == total - 4
    assert snap["sender"]["retained_seqs"] == list(range(4, total))

    for seq in range(4, total):
        s.arrive("B", seq)

    # 6) Late A copies arrive after everything is already complete.
    s.release_inflight("A")
    assert s.complete
    assert s.download_bytes() == payload
    snap = s.snapshot()
    assert snap["receiver"]["duplicates_ignored"] == total - 4
    assert snap["sender"]["retained_count"] == 0
    assert snap["ack"]["data_ack_bytes"] == len(payload)


def test_sender_retains_subflow_acked_until_data_ack():
    payload = b"t" * 300
    s = make_session(payload, cap=4, piece_size=100)  # 3 pieces
    for seq in (0, 1, 2):
        s.dispatch("A", seq)
    s.arrive("A", 2)
    s.arrive("A", 0)
    s.arrive("A", 1)
    snap = s.snapshot()
    assert snap["ack"]["data_ack_pieces"] == 3
    assert snap["sender"]["retained_count"] == 0
    assert s.complete
    assert s.download_bytes() == payload


def test_retransmit_skips_already_released_and_reports_when_nothing_left():
    payload = b"u" * 200
    s = make_session(payload, cap=2, piece_size=100)
    s.dispatch("A", 0)
    s.arrive("A", 0)
    s.dispatch("B", 1)
    s.arrive("B", 1)
    with pytest.raises(DrillError):
        s.retransmit("A")
    with pytest.raises(DrillError):
        s.dispatch("A", 0)


def test_arrive_from_down_link_requires_late_release():
    payload = b"v" * 200
    s = make_session(payload, piece_size=100)
    s.dispatch("A", 0)
    s.set_link("A", False)
    with pytest.raises(DrillError):
        s.arrive("A", 0)
    snap = s.arrive("A", 0, allow_down=True)
    assert snap["ack"]["data_ack_bytes"] == 100


def test_zero_cache_still_accepts_in_order_only():
    payload = b"w" * 300
    s = make_session(payload, cap=0, piece_size=100)
    s.dispatch("A", 1)
    s.arrive("A", 1)
    snap = s.snapshot()
    assert snap["receiver"]["cache_count"] == 0
    assert snap["receiver"]["cache_rejected"] == 1
    s.dispatch("A", 0)
    s.arrive("A", 0)
    assert s.snapshot()["ack"]["data_ack_bytes"] == 100
    s.dispatch("A", 1)
    s.arrive("A", 1)
    assert s.snapshot()["ack"]["data_ack_bytes"] == 200


def test_retransmit_both_round_robin_and_no_duplicate_queue():
    payload = b"m" * 800
    s = make_session(payload, cap=4, piece_size=100)  # 8 pieces
    s.retransmit("both")
    snap = s.snapshot()
    a = snap["ack"]["links"]["A"]["inflight_seqs"]
    b = snap["ack"]["links"]["B"]["inflight_seqs"]
    assert sorted(a + b) == list(range(8))
    assert a == [0, 2, 4, 6] and b == [1, 3, 5, 7]

    # Asking again must not queue the same fragment twice on the same link;
    # it can still be pushed onto the other subflow's independent queue.
    with pytest.raises(DrillError):
        s.retransmit("both")

    s.retransmit("B")
    snap = s.snapshot()
    assert snap["ack"]["links"]["B"]["inflight_seqs"] == [1, 3, 5, 7, 0, 2, 4, 6]
    assert snap["ack"]["links"]["A"]["inflight_seqs"] == [0, 2, 4, 6]
    with pytest.raises(DrillError):
        s.retransmit("B")


def test_retransmit_both_skips_down_link():
    payload = b"n" * 300
    s = make_session(payload, cap=4, piece_size=100)
    s.set_link("A", False)
    s.retransmit("both")
    snap = s.snapshot()
    assert snap["ack"]["links"]["A"]["inflight_count"] == 0
    assert sorted(snap["ack"]["links"]["B"]["inflight_seqs"]) == [0, 1, 2]
    s.set_link("B", False)
    with pytest.raises(DrillError):
        s.retransmit("both")


def test_release_inflight_requires_cut_link():
    s = make_session(b"o" * 300, piece_size=100)
    s.dispatch("A", 0)
    with pytest.raises(DrillError, match="仍在线"):
        s.release_inflight("A")
    s.set_link("A", False)
    snap = s.release_inflight("A")
    assert snap["ack"]["data_ack_bytes"] == 100


def test_piece_count_limit():
    with pytest.raises(DrillError, match="片数超过上限"):
        DrillSession("big", b"x" * 4096, cache_cap=2, piece_size=4)


def test_dispatch_is_not_allowed_on_down_link():
    s = make_session(b"a" * 400, piece_size=100)
    s.set_link("B", False)
    with pytest.raises(DrillError):
        s.dispatch("B", 0)


def test_empty_and_oversized_cache_cap_rejected():
    with pytest.raises(DrillError):
        DrillSession("e", b"", cache_cap=0)
    with pytest.raises(DrillError):
        DrillSession("e", b"x", cache_cap=-1)
    with pytest.raises(DrillError):
        DrillSession("e", b"x", cache_cap=257)
