import hashlib
import io

import pytest

from mptcp_drill.app import create_app
from mptcp_drill.core import DrillStore


@pytest.fixture()
def client():
    app = create_app(DrillStore())
    app.config.update(TESTING=True)
    return app.test_client()


def start(client, payload=b"hello mptcp world\n" * 40, cap=2, piece_size="100"):
    data = {"file": (io.BytesIO(payload), "note.txt"), "cache_cap": str(cap)}
    if piece_size:
        data["piece_size"] = piece_size
    res = client.post("/api/session", data=data, content_type="multipart/form-data")
    assert res.status_code == 201, res.get_json()
    return res.get_json()["state"]


def test_index_loads_without_session(client):
    res = client.get("/")
    assert res.status_code == 200
    body = res.data.decode()
    assert "MPTCP" in body


def test_upload_requires_file(client):
    res = client.post("/api/session", data={}, content_type="multipart/form-data")
    assert res.status_code == 400
    assert "选择" in res.get_json()["error"]


def test_upload_validation_cache_cap(client):
    def post(cap, piece_size="100"):
        return client.post(
            "/api/session",
            data={
                "file": (io.BytesIO(b"abc"), "a.txt"),
                "cache_cap": cap,
                "piece_size": piece_size,
            },
            content_type="multipart/form-data",
        )

    assert post("x").status_code == 400
    assert post("999").status_code == 400
    assert post("2", piece_size="100000").status_code == 400
    assert post("2", piece_size="1").status_code == 400


def test_up_accepts_boolean_strings_but_rejects_junk(client):
    start(client, b"x" * 300, cap=2, piece_size="100")
    assert client.post("/api/link", json={"link": "A", "up": "false"}).status_code == 200
    snap = client.get("/api/state").get_json()["state"]
    assert snap["ack"]["links"]["A"]["up"] is False
    assert client.post("/api/link", json={"link": "A", "up": "maybe"}).status_code == 400


def test_release_inflight_requires_down_link(client):
    start(client, b"x" * 300, cap=2, piece_size="100")
    client.post("/api/dispatch", json={"link": "A", "seq": 0})
    assert client.post("/api/release_inflight", json={"link": "A"}).status_code == 409
    client.post("/api/link", json={"link": "A", "up": False})
    assert client.post("/api/release_inflight", json={"link": "A"}).status_code == 200


def test_auto_piece_size(client):
    payload = b"a" * 50000
    state = start(client, payload, cap=4, piece_size="")
    assert 1 < state["session"]["piece_count"] <= 128
    assert state["session"]["piece_size"] >= 64


def test_full_drill_over_api(client):
    payload = bytes(range(256)) * 8  # 2048 bytes
    state = start(client, payload, cap=2, piece_size="256")
    assert state["session"]["piece_count"] == 8

    # Out-of-order first: #2, #3 fill the cache.
    for seq in (2, 3):
        assert client.post("/api/dispatch", json={"link": "A", "seq": seq}).status_code == 200
        assert client.post("/api/arrive", json={"link": "A", "seq": seq}).status_code == 200
    snap = client.get("/api/state").get_json()["state"]
    assert snap["receiver"]["cache_count"] == 2

    # #5 rejected while full.
    client.post("/api/dispatch", json={"link": "B", "seq": 5})
    client.post("/api/arrive", json={"link": "B", "seq": 5})
    snap = client.get("/api/state").get_json()["state"]
    assert snap["receiver"]["cache_rejected"] == 1

    # Fill the gap: #0 then #1.
    for seq in (0, 1):
        client.post("/api/dispatch", json={"link": "B", "seq": seq})
        client.post("/api/arrive", json={"link": "B", "seq": seq})
    snap = client.get("/api/state").get_json()["state"]
    assert snap["ack"]["data_ack_pieces"] == 4
    assert snap["receiver"]["cache_count"] == 0

    # Queue 4..7 on A, then cut it.
    for seq in range(4, 8):
        client.post("/api/dispatch", json={"link": "A", "seq": seq})
    client.post("/api/link", json={"link": "A", "up": False})

    # Retransmit on B, deliver everything there.
    client.post("/api/retransmit", json={"link": "B"})
    for seq in range(4, 8):
        client.post("/api/arrive", json={"link": "B", "seq": seq})

    # Late A copies are deduplicated.
    client.post("/api/release_inflight", json={"link": "A"})
    snap = client.get("/api/state").get_json()["state"]
    assert snap["session"]["complete"] is True
    assert snap["receiver"]["duplicates_ignored"] == 4
    assert snap["sender"]["retained_count"] == 0
    assert snap["ack"]["data_ack_bytes"] == len(payload)

    dl = client.get("/download")
    assert dl.status_code == 200
    assert dl.data == payload
    assert hashlib.sha256(dl.data).hexdigest() == snap["session"]["sha256"]


def test_download_blocked_until_complete(client):
    start(client, b"abc" * 100, cap=2, piece_size="100")
    res = client.get("/download")
    assert res.status_code == 409


def test_api_errors_and_unknown_session(client):
    res = client.post("/api/dispatch", json={"link": "A"})
    assert res.status_code == 404

    start(client, b"x" * 300, cap=2, piece_size="100")
    assert client.post("/api/dispatch", json={"link": "C"}).status_code == 400
    assert client.post("/api/dispatch", json={"link": "A", "seq": 99}).status_code == 400
    assert client.post("/api/link", json={"link": "A"}).status_code == 400
    assert client.post("/api/arrive", json={"link": "A"}).status_code == 409


def test_oversized_upload_rejected(client):
    big = b"z" * (1024 * 1024 + 1)
    res = client.post(
        "/api/session",
        data={"file": (io.BytesIO(big), "big.bin"), "cache_cap": "2"},
        content_type="multipart/form-data",
    )
    assert res.status_code in (400, 413)


def test_healthz(client):
    assert client.get("/healthz").get_json() == {"ok": True}


def _plan_session(client, cap=8, piece_size="100", payload=b"p" * 800):
    res = client.post(
        "/api/session",
        data={
            "file": (io.BytesIO(payload), "plan.txt"),
            "cache_cap": str(cap),
            "piece_size": piece_size,
        },
        content_type="multipart/form-data",
    )
    assert res.status_code == 201
    return res.get_json()["state"]


def test_plan_and_apply_over_api(client):
    _plan_session(client)
    # A holds the gap fragment #1; B delivers #0 first then gets ahead.
    client.post("/api/dispatch", json={"link": "A", "seq": 1})
    client.post("/api/dispatch", json={"link": "B", "seq": 0})
    client.post("/api/dispatch", json={"link": "B", "seq": 2})

    res = client.post("/api/plan_inflight_release")
    assert res.status_code == 200
    body = res.get_json()
    plan = body["plan"]
    assert plan["required_cap"] == plan["peak_cache_count"]
    assert plan["basis"]["links_up"] == {"A": True, "B": True}
    assert all(set(step) >= {"link", "seq"} for step in plan["arrival_order"])
    assert body["state"]["session"]["cache_cap"] == 8  # planning changes nothing

    res = client.post("/api/apply_cache_plan", json={"plan": plan})
    assert res.status_code == 200
    assert res.get_json()["state"]["session"]["cache_cap"] == plan["required_cap"]


def test_plan_api_requires_up_links_and_inflight(client):
    _plan_session(client)
    # Empty queues.
    assert client.post("/api/plan_inflight_release").status_code == 409
    client.post("/api/dispatch", json={"link": "A", "seq": 0})
    client.post("/api/link", json={"link": "B", "up": False})
    # A down-link pair cannot be planned.
    assert client.post("/api/plan_inflight_release").status_code == 409


def test_apply_plan_rejects_stale_plan_after_queue_change(client):
    _plan_session(client)
    client.post("/api/dispatch", json={"link": "A", "seq": 1})
    client.post("/api/dispatch", json={"link": "B", "seq": 0})
    plan = client.post("/api/plan_inflight_release").get_json()["plan"]

    # Queue changes after the calculation: application must be refused.
    client.post("/api/dispatch", json={"link": "B", "seq": 2})
    res = client.post("/api/apply_cache_plan", json={"plan": plan})
    assert res.status_code == 409
    assert "在途队列" in res.get_json()["error"]
    snap = client.get("/api/state").get_json()["state"]
    assert snap["session"]["cache_cap"] == 8


def test_apply_plan_requires_plan_body(client):
    _plan_session(client)
    client.post("/api/dispatch", json={"link": "A", "seq": 0})
    res = client.post("/api/apply_cache_plan", json={})
    assert res.status_code == 400


def test_full_flow_duplicate_gapfill_and_replan_after_change(client):
    """End-to-end take on the brief's three trial scenarios:
    duplicate arrival, gap filling, and a queue changing after planning."""
    state = _plan_session(client, cap=2, payload=b"p" * 600)
    assert state["session"]["piece_count"] == 6

    # --- duplicate arrival: #1 is in flight on both links and arrives twice
    client.post("/api/dispatch", json={"link": "A", "seq": 1})
    client.post("/api/dispatch", json={"link": "B", "seq": 1})
    client.post("/api/dispatch", json={"link": "B", "seq": 0})
    client.post("/api/arrive", json={"link": "B", "seq": 0})  # gap filled
    client.post("/api/arrive", json={"link": "B", "seq": 1})
    client.post("/api/arrive", json={"link": "A", "seq": 1})  # duplicate copy
    snap = client.get("/api/state").get_json()["state"]
    assert snap["receiver"]["duplicates_ignored"] == 1

    # Populate both queues again before planning.
    client.post("/api/dispatch", json={"link": "A", "seq": 3})
    client.post("/api/dispatch", json={"link": "B", "seq": 2})
    client.post("/api/dispatch", json={"link": "B", "seq": 4})

    # --- plan while both links carry in-flight fragments
    plan_res = client.post("/api/plan_inflight_release")
    assert plan_res.status_code == 200
    plan = plan_res.get_json()["plan"]
    required = plan["required_cap"]

    # the queues change before applying -> guarded refusal, old cap kept
    client.post("/api/dispatch", json={"link": "A", "seq": 5})
    res = client.post("/api/apply_cache_plan", json={"plan": plan})
    assert res.status_code == 409
    assert client.get("/api/state").get_json()["state"]["session"]["cache_cap"] == 2

    # --- replan on the new state and apply
    plan2 = client.post("/api/plan_inflight_release").get_json()["plan"]
    applied = client.post("/api/apply_cache_plan", json={"plan": plan2})
    assert applied.status_code == 200
    snap = client.get("/api/state").get_json()["state"]
    assert snap["session"]["cache_cap"] == plan2["required_cap"]

    # --- gap filling: replay the worst-case order; nothing is refused
    before = snap["receiver"]["cache_rejected"]
    for step in plan2["arrival_order"]:
        client.post("/api/arrive", json={"link": step["link"], "seq": step["seq"]})
    snap = client.get("/api/state").get_json()["state"]
    assert snap["receiver"]["cache_rejected"] == before
    assert snap["ack"]["data_ack_pieces"] == 6
    assert snap["session"]["complete"] is True
    assert client.get("/download").data == b"p" * 600
    assert required >= 0

