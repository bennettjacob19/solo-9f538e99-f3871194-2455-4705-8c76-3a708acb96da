#!/usr/bin/env python3
"""End-to-end drill against a running server: full cache, cut a link, finish.

Usage: python3 scripts/e2e_drill.py [base_url]
"""

import hashlib
import io
import json
import os
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("BASE_URL", "http://127.0.0.1:8000")
PAYLOAD = bytes(range(256)) * 48  # 12288 bytes
PIECE = 512  # 24 fragments
CAP = 3


def post(path, body):
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.loads(res.read())


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as res:
        return res.read()


def upload():
    boundary = "----drillboundary42"
    parts = []
    parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"cache_cap\"\r\n\r\n{CAP}\r\n".encode())
    parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"piece_size\"\r\n\r\n{PIECE}\r\n".encode())
    parts.append(
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"e2e.bin\"\r\n"
        f"Content-Type: application/octet-stream\r\n\r\n".encode()
        + PAYLOAD
        + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode())
    req = urllib.request.Request(
        BASE + "/api/session",
        data=b"".join(parts),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.loads(res.read())["state"]


def check(label, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {label} {detail}")
    if not cond:
        raise SystemExit(1)


print(f"== 上传 {len(PAYLOAD)} 字节，{len(PAYLOAD)//PIECE} 片，乱序缓存上限 {CAP} ==")
state = upload()
pid = state["session"]["id"]
print(f"会话 {pid}，自动校验 SHA-256 {state['session']['sha256'][:16]}…")

# 1. 乱序片填满缓存（缺口在 #0）
for seq in (1, 2, 3):
    post("/api/dispatch", {"link": "A", "seq": seq})
    post("/api/arrive", {"link": "A", "seq": seq})
state = json.loads(get("/api/state"))["state"]
check("乱序缓存填满", state["receiver"]["cache_count"] == CAP,
      f"{state['receiver']['cache_count']}/{CAP}，等待缺口 #{state['receiver']['rcv_next']}")

# 2. 满缓存时非缺口片段被拒
post("/api/dispatch", {"link": "B", "seq": 6})
post("/api/arrive", {"link": "B", "seq": 6})
state = json.loads(get("/api/state"))["state"]
check("满缓存拒绝非缺口片段", state["receiver"]["cache_rejected"] == 1)

# 3. 正好补缺口的 #0 在满缓存时被收下，并一次排出 #1/#2/#3
post("/api/dispatch", {"link": "B", "seq": 0})
post("/api/arrive", {"link": "B", "seq": 0})
state = json.loads(get("/api/state"))["state"]
check("满缓存仍收下补缺口片段", state["ack"]["data_ack_pieces"] == 4,
      f"连续 {state['ack']['data_ack_pieces']} 片，缓存 {state['receiver']['cache_count']}")

# 4. 其余片段全部扔到 A，然后断链
remaining = list(range(4, len(PAYLOAD) // PIECE))
for seq in remaining:
    post("/api/dispatch", {"link": "A", "seq": seq})
post("/api/link", {"link": "A", "up": False})
state = json.loads(get("/api/state"))["state"]
check("断链后在途片段保留", state["ack"]["links"]["A"]["inflight_count"] == len(remaining))
check("发送端保留未确认片段", state["sender"]["retained_count"] == len(remaining),
      f"保留 {state['sender']['retained_seqs'][:3]}…")

# 5. 用 B 补送并全部到达
post("/api/retransmit", {"link": "B"})
for seq in remaining:
    post("/api/arrive", {"link": "B", "seq": seq})
state = json.loads(get("/api/state"))["state"]
check("B 路补送后完成", state["session"]["complete"] is True)
check("发送端全部释放", state["sender"]["retained_count"] == 0)

# 6. 迟到副本不重复交付
before_ack = state["ack"]["data_ack_bytes"]
post("/api/release_inflight", {"link": "A"})
state = json.loads(get("/api/state"))["state"]
check("迟到副本不推进数据级确认", state["ack"]["data_ack_bytes"] == before_ack)
check("迟到副本被丢弃", state["receiver"]["duplicates_ignored"] == len(remaining),
      f"丢弃 {state['receiver']['duplicates_ignored']}")

# 7. 下载与原文逐字节一致
body = get("/download")
check("下载内容一致", body == PAYLOAD, f"sha256={hashlib.sha256(body).hexdigest()[:16]}…")

# ===========================================================================
# 8. 双路在途放行核算（新会话，隔离上面的断链状态）
# ===========================================================================
PLAN_CAP = 4
state = upload()
# upload() 固定用 CAP=3 建会话；为核算场景重建一个 4 片上限的会话
boundary = "----planboundary7"
parts = [
    f"--{boundary}\r\nContent-Disposition: form-data; name=\"cache_cap\"\r\n\r\n{PLAN_CAP}\r\n".encode(),
    f"--{boundary}\r\nContent-Disposition: form-data; name=\"piece_size\"\r\n\r\n{PIECE}\r\n".encode(),
    (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"plan.bin\"\r\n"
        f"Content-Type: application/octet-stream\r\n\r\n".encode()
        + PAYLOAD + b"\r\n"
    ),
    f"--{boundary}--\r\n".encode(),
]
req = urllib.request.Request(
    BASE + "/api/session",
    data=b"".join(parts),
    headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    method="POST",
)
with urllib.request.urlopen(req, timeout=10) as res:
    state = json.loads(res.read())["state"]
check("核算会话已建立", state["session"]["cache_cap"] == PLAN_CAP)

# 8.1 双路都有在途：A=[1,4]，B=[0,2,3]
for seq in (1, 4):
    post("/api/dispatch", {"link": "A", "seq": seq})
for seq in (0, 2, 3):
    post("/api/dispatch", {"link": "B", "seq": seq})
with urllib.request.urlopen(
    urllib.request.Request(
        BASE + "/api/plan_inflight_release",
        data=b"{}",
        headers={"Content-Type": "application/json"},
        method="POST",
    ),
    timeout=10,
) as res:
    plan_body = json.loads(res.read())
plan = plan_body["plan"]
check("核算给出最小上限", plan["required_cap"] == plan["peak_cache_count"] >= 2,
      f"required={plan['required_cap']}")
check("到达顺序保持各路 FIFO",
      [s["seq"] for s in plan["arrival_order"] if s["link"] == "A"] == [1, 4]
      and [s["seq"] for s in plan["arrival_order"] if s["link"] == "B"] == [0, 2, 3])
check("核算不动当前上限", plan_body["state"]["session"]["cache_cap"] == PLAN_CAP)

# 8.2 队列变化后旧核算必须被拒，原上限保留
post("/api/dispatch", {"link": "A", "seq": 5})
try:
    req = urllib.request.Request(
        BASE + "/api/apply_cache_plan",
        data=json.dumps({"plan": plan}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    urllib.request.urlopen(req, timeout=10)
    check("队列变化后拒绝旧核算", False)
except urllib.error.HTTPError as exc:
    err = json.loads(exc.read())["error"]
    check("队列变化后拒绝旧核算", exc.code == 409 and "在途队列" in err, err)
state = json.loads(get("/api/state"))["state"]
check("拒绝后保留原上限", state["session"]["cache_cap"] == PLAN_CAP)

# 8.3 重新核算并套用
with urllib.request.urlopen(
    urllib.request.Request(
        BASE + "/api/plan_inflight_release",
        data=b"{}",
        headers={"Content-Type": "application/json"},
        method="POST",
    ),
    timeout=10,
) as res:
    plan2 = json.loads(res.read())["plan"]
req = urllib.request.Request(
    BASE + "/api/apply_cache_plan",
    data=json.dumps({"plan": plan2}).encode(),
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(req, timeout=10) as res:
    applied = json.loads(res.read())["state"]
check("套用新核算上限",
      applied["session"]["cache_cap"] == plan2["required_cap"],
      f"cap={applied['session']['cache_cap']}")

# 8.4 按最坏顺序放行，全程 0 拒收
rejected_before = applied["receiver"]["cache_rejected"]
for step in plan2["arrival_order"]:
    post("/api/arrive", {"link": step["link"], "seq": step["seq"]})
state = json.loads(get("/api/state"))["state"]
check("最坏顺序全程不拒收", state["receiver"]["cache_rejected"] == rejected_before)

# 其余尚未发送的片段双路补送；两路交替到达（模拟真实交错，避免单侧堆满缓存）
post("/api/retransmit", {"link": "both"})
while True:
    state = json.loads(get("/api/state"))["state"]
    progress = False
    for lid in ("A", "B"):
        seqs = state["ack"]["links"][lid]["inflight_seqs"]
        if seqs:
            post("/api/arrive", {"link": lid, "seq": seqs[0]})
            progress = True
    if not progress:
        break
state = json.loads(get("/api/state"))["state"]
check("核算场景最终完成", state["session"]["complete"] is True)
check("核算场景下载一致", get("/download") == PAYLOAD)

print("\n全部检查通过 ✅")
