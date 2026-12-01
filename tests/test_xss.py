import io
import re

from mptcp_drill.app import create_app
from mptcp_drill.core import DrillStore


def test_index_embeds_state_safely():
    app = create_app(DrillStore())
    client = app.test_client()
    client.post(
        "/api/session",
        data={
            "file": (io.BytesIO(b"payload" * 50), "</script><b>.bin"),
            "cache_cap": "2",
            "piece_size": "100",
        },
        content_type="multipart/form-data",
    )
    html = client.get("/").data.decode()
    match = re.search(
        r'<script id="initial-state" type="application/json">(.*?)</script>',
        html,
        re.S,
    )
    assert match, "initial state script block missing"
    body = match.group(1)
    assert "</script" not in body.lower()
    assert "<" not in body and ">" not in body


def test_filename_is_sanitised():
    app = create_app(DrillStore())
    client = app.test_client()
    res = client.post(
        "/api/session",
        data={"file": (io.BytesIO(b"abcde" * 20), "../../etc/passwd"), "cache_cap": "2"},
        content_type="multipart/form-data",
    )
    assert res.status_code == 201
    state = res.get_json()["state"]
    assert state["session"]["file_name"] == "passwd"
