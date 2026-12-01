"""In-memory MPTCP-style multi-path upload drill.

Two acknowledgement levels are modelled:

* Subflow ACK: a fragment arrived over a particular simulated link.  It does
  not release the sender's copy.
* Data ACK: every byte before the offset has arrived.  Only this cumulative
  acknowledgement releases sender-retained fragments.

The receiver buffers out-of-order fragments up to a fragment-count limit.  A
fragment that exactly fills the current gap is always accepted, even while the
out-of-order cache is full, so the data-level ACK can advance and drain it.
"""

from __future__ import annotations

import hashlib
import sys
import threading
import uuid
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Deque, Dict, List, Optional

DEFAULT_PIECE_SIZE = 4096
DEFAULT_MAX_FILE_BYTES = 1024 * 1024
MIN_CACHE_LIMIT = 0
MAX_CACHE_LIMIT = 256
MAX_PIECES = 512
MAX_EVENTS = 300
LINK_IDS = ("A", "B")


class DrillError(Exception):
    """An action that cannot be applied in the current drill state."""

    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.message = message
        self.status = status


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _clean_file_name(name: Optional[str]) -> str:
    base = (name or "").replace("\\", "/").rsplit("/", 1)[-1].strip()
    if not base:
        return "upload.bin"
    return base[:160]


@dataclass
class Piece:
    seq: int
    start: int
    end: int
    data: bytes
    sends: int = 0
    subflow_acks: int = 0
    ack_links: Dict[str, int] = field(default_factory=lambda: {"A": 0, "B": 0})
    last_link: Optional[str] = None


@dataclass
class Attempt:
    seq: int
    link: str
    number: int


@dataclass
class LinkState:
    link_id: str
    up: bool = True
    inflight: Deque[Attempt] = field(default_factory=deque)
    delivered: int = 0
    highest_seq: Optional[int] = None
    duplicate_arrivals: int = 0
    bytes_delivered: int = 0


class DrillSession:
    """A single upload drill.  All public methods are serialised by a lock."""

    def __init__(
        self,
        file_name: str,
        data: bytes,
        cache_cap: int = 8,
        piece_size: int = DEFAULT_PIECE_SIZE,
        round_no: int = 1,
    ):
        if not data:
            raise DrillError("文件为空，无法演练", 400)
        try:
            cache_cap = int(cache_cap)
        except (TypeError, ValueError):
            raise DrillError("乱序缓存上限必须是整数", 400) from None
        if not MIN_CACHE_LIMIT <= cache_cap <= MAX_CACHE_LIMIT:
            raise DrillError(
                f"乱序缓存上限需在 {MIN_CACHE_LIMIT}–{MAX_CACHE_LIMIT} 片之间", 400
            )
        try:
            round_no = int(round_no)
        except (TypeError, ValueError):
            raise DrillError("轮次必须是整数", 400) from None
        if round_no < 1:
            raise DrillError("轮次必须是正整数", 400)
        try:
            piece_size = int(piece_size)
        except (TypeError, ValueError):
            raise DrillError("片长必须是整数", 400) from None
        if piece_size <= 0:
            raise DrillError("片长必须为正数", 400)
        if -(-len(data) // piece_size) > MAX_PIECES:
            raise DrillError(
                f"片数超过上限 {MAX_PIECES}（当前每片 {piece_size} 字节），请增大每片字节",
                400,
            )

        self.id = uuid.uuid4().hex[:12]
        self.file_name = _clean_file_name(file_name)
        self.data = bytes(data)
        self.file_size = len(self.data)
        self.sha256 = hashlib.sha256(self.data).hexdigest()
        self.piece_size = piece_size
        self.pieces: List[Piece] = []
        for seq, start in enumerate(range(0, self.file_size, self.piece_size)):
            self.pieces.append(
                Piece(
                    seq=seq,
                    start=start,
                    end=min(start + self.piece_size, self.file_size),
                    data=self.data[start : start + self.piece_size],
                )
            )
        self.piece_count = len(self.pieces)
        self.cache_cap = cache_cap
        self.round_no = round_no
        self.created_at = _utc_now()
        self.completed_at: Optional[str] = None

        self.links: Dict[str, LinkState] = {lid: LinkState(lid) for lid in LINK_IDS}
        self.rcv_next = 0
        self.data_ack = 0
        self.cache: "OrderedDict[int, bytes]" = OrderedDict()
        self.chunks: List[bytes] = []
        self.duplicates_ignored = 0
        self.cache_rejected = 0
        self.arrivals = 0
        self.events: Deque[dict] = deque(maxlen=MAX_EVENTS)
        self._event_seq = 0
        self._lock = threading.RLock()
        self._log("session", f"创建演练：{self.file_name}，{self.piece_count} 片，缓存上限 {cache_cap} 片")

    # ------------------------------------------------------------------ utils
    def _log(self, kind: str, message: str, link: Optional[str] = None,
             seq: Optional[int] = None, level: str = "info") -> None:
        self._event_seq += 1
        self.events.appendleft(
            {
                "id": self._event_seq,
                "at": _utc_now(),
                "kind": kind,
                "message": message,
                "link": link,
                "seq": seq,
                "level": level,
            }
        )

    def _check_link(self, link: str) -> LinkState:
        if link not in self.links:
            raise DrillError(f"未知链路 {link!r}", 400)
        return self.links[link]

    def _check_seq(self, seq: int) -> Piece:
        try:
            seq = int(seq)
        except (TypeError, ValueError):
            raise DrillError("片号必须是整数", 400) from None
        if not 0 <= seq < self.piece_count:
            raise DrillError(f"片号需在 0–{self.piece_count - 1} 之间", 400)
        return self.pieces[seq]

    def _inflight_seqs(self, link: str) -> List[int]:
        return [a.seq for a in self.links[link].inflight]

    # ------------------------------------------------------------- sender ops
    def dispatch(self, link: str, seq: Optional[int] = None) -> dict:
        """Place a fragment on a link's in-flight queue (sender side)."""
        with self._lock:
            st = self._check_link(link)
            if not st.up:
                raise DrillError(f"链路 {link} 已断开，不能发送新片段")
            if seq is None:
                inflight = set(self._inflight_seqs(link))
                seq = next(
                    (
                        p.seq
                        for p in self.pieces
                        if p.end > self.data_ack and p.seq not in inflight
                    ),
                    None,
                )
                if seq is None:
                    raise DrillError(f"链路 {link} 上没有可再发送的片段")
            piece = self._check_seq(seq)
            if piece.end <= self.data_ack:
                raise DrillError(f"片段 #{piece.seq} 已被数据级确认，发送端已释放")
            if any(a.seq == piece.seq for a in st.inflight):
                raise DrillError(f"片段 #{piece.seq} 已在链路 {link} 的在途队列中")

            piece.sends += 1
            piece.last_link = link
            st.inflight.append(Attempt(seq=piece.seq, link=link, number=piece.sends))
            self._log(
                "dispatch",
                f"发送端：片段 #{piece.seq} → 链路 {link}（第 {piece.sends} 次发送，在途）",
                link,
                piece.seq,
            )
            return self.snapshot()

    def set_link(self, link: str, up: bool) -> dict:
        with self._lock:
            st = self._check_link(link)
            up = bool(up)
            if st.up == up:
                self._log("link", f"链路 {link} 已经是{'在线' if up else '断开'}状态", link)
                return self.snapshot()
            st.up = up
            if up:
                self._log("link", f"链路 {link} 恢复在线", link, level="good")
            else:
                self._log(
                    "link",
                    f"链路 {link} 断开，停止新发送；在途 {len(st.inflight)} 片可稍后放行（迟到到达）",
                    link,
                    level="warn",
                )
            return self.snapshot()

    def retransmit(self, link: Optional[str] = None) -> dict:
        """Send every fragment not yet covered by the data ACK.

        ``link`` may be ``"A"``, ``"B"`` or ``None``/``"both"``.  With both
        links online, missing fragments are spread round-robin; a fragment is
        never queued twice on the same link.
        """
        with self._lock:
            if link in (None, "both"):
                targets = [lid for lid, st in self.links.items() if st.up]
                if not targets:
                    raise DrillError("两条链路都已断开，无法补送")
            else:
                st = self._check_link(link)
                if not st.up:
                    raise DrillError(f"链路 {link} 已断开，不能补送")
                targets = [link]

            inflight = {lid: set(self._inflight_seqs(lid)) for lid in targets}
            count = 0
            for piece in self.pieces:
                if piece.end <= self.data_ack:
                    continue
                if any(piece.seq in inflight[lid] for lid in targets):
                    # Already on the wire somewhere among the target links.
                    continue
                target = targets[count % len(targets)]
                piece.sends += 1
                piece.last_link = target
                self.links[target].inflight.append(
                    Attempt(seq=piece.seq, link=target, number=piece.sends)
                )
                inflight[target].add(piece.seq)
                count += 1
            if count == 0:
                raise DrillError(
                    "没有需要补送的片段（均已在途或已被数据级确认）"
                )
            self._log(
                "retransmit",
                f"补送：{'/'.join(targets)} 排入 {count} 个未获数据级确认的片段",
                None,
                level="good",
            )
            return self.snapshot()

    # ----------------------------------------------------------- receiver ops
    def arrive(
        self,
        link: str,
        seq: Optional[int] = None,
        allow_down: bool = False,
        log: bool = True,
    ) -> dict:
        """Deliver one in-flight fragment from a link to the receiver."""
        with self._lock:
            st = self._check_link(link)
            if not st.up and not allow_down:
                raise DrillError(
                    f"链路 {link} 已断开；如需放行断链前的在途片段，请使用“迟到放行”"
                )
            want: Optional[int] = None
            if seq is not None:
                try:
                    want = int(seq)
                except (TypeError, ValueError):
                    raise DrillError("片号必须是整数", 400) from None
            idx = None
            for i, attempt in enumerate(st.inflight):
                if want is None or attempt.seq == want:
                    idx = i
                    break
            if idx is None:
                if seq is None:
                    raise DrillError(f"链路 {link} 没有在途片段")
                raise DrillError(f"片段 #{seq} 不在链路 {link} 的在途队列中")
            attempt = st.inflight[idx]
            del st.inflight[idx]
            piece = self.pieces[attempt.seq]

            late = not st.up
            self.arrivals += 1
            st.delivered += 1
            st.bytes_delivered += len(piece.data)
            if st.highest_seq is None or piece.seq > st.highest_seq:
                st.highest_seq = piece.seq
            piece.subflow_acks += 1
            piece.ack_links[link] += 1
            piece.last_link = link

            outcome = self._receive(piece)
            if outcome == "duplicate":
                st.duplicate_arrivals += 1
                self.duplicates_ignored += 1
            if log:
                prefix = "迟到到达" if late else "到达"
                detail = {
                    "contiguous": f"数据级确认推进到 {self.data_ack} 字节",
                    "cached": f"乱序缓存 {len(self.cache)}/{self.cache_cap}",
                    "duplicate": "数据已存在，丢弃迟到副本（子流确认仍记账）",
                    "cache_full": "乱序缓存已满且非缺口片段，拒绝数据级交付，待补送",
                }[outcome]
                level = "warn" if outcome == "cache_full" else (
                    "good" if outcome == "contiguous" else "info"
                )
                self._log(
                    "arrive",
                    f"{prefix}：片段 #{piece.seq} ← 链路 {link}；{detail}",
                    link,
                    piece.seq,
                    level=level,
                )
            return self.snapshot()

    def _receive(self, piece: Piece) -> str:
        if piece.seq < self.rcv_next or piece.seq in self.cache:
            return "duplicate"
        if piece.seq == self.rcv_next:
            self._accept_contiguous(piece)
            return "contiguous"
        if len(self.cache) < self.cache_cap:
            self.cache[piece.seq] = piece.data
            return "cached"
        # A fragment that exactly fills the current gap is never refused.
        # Here seq > rcv_next, so it cannot fill the gap.  Refuse it.
        self.cache_rejected += 1
        return "cache_full"

    def _accept_contiguous(self, piece: Piece) -> None:
        self.chunks.append(piece.data)
        self.rcv_next += 1
        self.data_ack = piece.end
        while self.rcv_next in self.cache:
            buffered = self.cache.pop(self.rcv_next)
            self.chunks.append(buffered)
            self.data_ack = self.pieces[self.rcv_next].end
            self.rcv_next += 1
        if self.rcv_next == self.piece_count and not self.completed_at:
            self.completed_at = _utc_now()
            self._log(
                "complete",
                f"接收端已按序拼出完整文件（{self.file_size} 字节），可下载",
                level="good",
            )

    def release_inflight(self, link: str) -> dict:
        """Force every in-flight fragment of a cut link to arrive late."""
        with self._lock:
            st = self._check_link(link)
            if st.up:
                raise DrillError(
                    f"链路 {link} 仍在线；请先断开再放行在途片段（在线片段请直接“到达”）"
                )
            count = len(st.inflight)
            if count == 0:
                raise DrillError(f"链路 {link} 没有在途片段")
            self._log(
                "release",
                f"放行链路 {link} 的在途片段 {count} 片（按在途顺序迟到到达）",
                link,
                level="warn",
            )
            for _ in range(count):
                self.arrive(link, allow_down=True, log=True)
            return self.snapshot()

    def arrive_all(self, link: str, allow_down: bool = False) -> dict:
        with self._lock:
            st = self._check_link(link)
            count = len(st.inflight)
            if count == 0:
                raise DrillError(f"链路 {link} 没有在途片段")
            if not st.up and not allow_down:
                raise DrillError(f"链路 {link} 已断开，请使用“迟到放行”")
            for _ in range(count):
                self.arrive(link, allow_down=allow_down, log=True)
            return self.snapshot()

    # ------------------------------------------------- in-flight release plan
    def plan_inflight_release(self) -> dict:
        """Compute the smallest cache cap guaranteeing no refusal while the
        current in-flight fragments drain.

        Both links must be online, no new fragment is enqueued during the
        drain, each link delivers in FIFO order, and the two links may
        interleave arbitrarily.  Existing receiver rules still apply:
        duplicates are ignored, the gap-filling fragment is always accepted,
        and the cache may keep accepting fragments until it is full.

        The worst case is found exactly with memoised search over the FIFO
        state space: the state is the two queue head positions, the next
        expected fragment and the set of cached fragments.  A gap fragment
        may be delivered early on purpose — that moves the next gap further
        ahead and can create *more* out-of-order cache pressure, so a greedy
        "delay every gap" rule is not optimal.  The search also reconstructs
        one concrete interleaving that attains the reported peak.
        """
        with self._lock:
            down = [lid for lid, st in self.links.items() if not st.up]
            if down:
                raise DrillError(
                    f"链路 {'/'.join(down)} 已断开：核算只在双路都在线时有效", 409
                )

            queues = {
                lid: list(self._inflight_seqs(lid)) for lid in LINK_IDS
            }
            if not queues["A"] and not queues["B"]:
                raise DrillError("两条链路的在途队列都为空，没有可放行的片段", 409)

            initial_cache = frozenset(self.cache.keys())
            q_a, q_b = queues["A"], queues["B"]
            memo: Dict[tuple, tuple] = {}
            prior_limit = sys.getrecursionlimit()
            sys.setrecursionlimit(max(prior_limit, len(q_a) + len(q_b) + 200))
            try:
                peak, order = self._search_release_plan(
                    q_a, q_b, memo, self.rcv_next, initial_cache
                )
            finally:
                sys.setrecursionlimit(prior_limit)
            peak = max(peak, len(initial_cache))
            steps = self._describe_plan_steps(order)

            basis = {
                "round_no": self.round_no,
                "session_id": self.id,
                "links_up": {lid: self.links[lid].up for lid in LINK_IDS},
                "inflight_seqs": {
                    lid: list(self._inflight_seqs(lid)) for lid in LINK_IDS
                },
                "data_ack_pieces": self.rcv_next,
                "data_ack_bytes": self.data_ack,
                "cache_seqs": list(self.cache.keys()),
                "initial_cache_count": len(self.cache),
                "current_cache_cap": self.cache_cap,
            }
            return {
                "required_cap": peak,
                "initial_cache_count": len(initial_cache),
                "peak_cache_count": peak,
                "arrival_order": order,
                "steps": steps,
                "basis": basis,
            }

    def _search_release_plan(self, q_a, q_b, memo, rcv, initial_cache):
        """Memoised worst-case search over the FIFO state space.

        A state is the two queue head positions, the next expected fragment
        and the cached set.  A gap fragment may be delivered early on purpose
        — that moves the next gap further ahead and can create more cache
        pressure — so every branch must be explored; the result is one
        interleaving that attains the globally worst cache occupancy.
        """

        def search(ia: int, ib: int, rcv_next: int, cached: frozenset):
            key = (ia, ib, rcv_next, cached)
            if key in memo:
                return memo[key]
            if ia == len(q_a) and ib == len(q_b):
                memo[key] = (len(cached), [])
                return memo[key]

            best_peak = -1
            best_steps: List[dict] = []
            for lid, q, idx in (("A", q_a, ia), ("B", q_b, ib)):
                if idx == len(q):
                    continue
                seq = q[idx]
                step = {"link": lid, "seq": seq}
                next_ia = idx + 1 if lid == "A" else ia
                next_ib = idx + 1 if lid == "B" else ib
                if seq < rcv_next or seq in cached:
                    peak, tail = search(next_ia, next_ib, rcv_next, cached)
                elif seq == rcv_next:
                    new_cache = set(cached)
                    cursor = rcv_next + 1
                    while cursor in new_cache:
                        new_cache.discard(cursor)
                        cursor += 1
                    step["fills_gap"] = True
                    peak, tail = search(next_ia, next_ib, cursor,
                                        frozenset(new_cache))
                else:
                    new_cache = set(cached)
                    new_cache.add(seq)
                    peak, tail = search(next_ia, next_ib, rcv_next,
                                        frozenset(new_cache))
                    peak = max(peak, len(new_cache))
                if peak > best_peak:
                    best_peak = peak
                    best_steps = [step] + tail
            memo[key] = (best_peak, best_steps)
            return memo[key]

        return search(0, 0, rcv, initial_cache)

    def _describe_plan_steps(self, order: List[dict]) -> List[dict]:
        """Replay the worst-case order under current receiver rules to label
        each step (cached / duplicate / gap-filling) for the UI table."""
        cached = set(self.cache.keys())
        rcv = self.rcv_next
        stages: List[dict] = []
        for step in order:
            seq = step["seq"]
            if seq < rcv or seq in cached:
                effect = "duplicate"
            elif seq == rcv:
                effect = "gap"
                rcv += 1
                while rcv in cached:
                    cached.discard(rcv)
                    rcv += 1
            else:
                effect = "cached"
                cached.add(seq)
            stages.append({"link": step["link"], "seq": seq, "effect": effect})
        return stages

    def apply_release_plan(self, plan: dict) -> dict:
        """Adopt a computed cap after re-checking every planning input.

        The round, both-link online state, the two in-flight queues, the
        data-level ACK progress and the cached fragment set must all match
        the moment the plan was computed, and the result must stay inside the
        allowed cap range.  On any mismatch nothing changes and the original
        cap is kept.
        """
        with self._lock:
            if not isinstance(plan, dict):
                raise DrillError("核算结果格式无效，已保留原缓存上限", 400)
            reasons = []

            raw_basis = plan.get("basis")
            basis = raw_basis if isinstance(raw_basis, dict) else {}
            if not isinstance(raw_basis, dict):
                reasons.append("核算依据 basis 缺失或格式无效")
            if basis.get("session_id") != self.id:
                reasons.append("会话已重建（核算属于另一次演练）")
            if basis.get("round_no") != self.round_no:
                reasons.append(
                    f"轮次不一致（核算时第 {basis.get('round_no')} 轮，"
                    f"当前第 {self.round_no} 轮）"
                )

            links_up = basis.get("links_up")
            if not isinstance(links_up, dict) or any(
                links_up.get(lid) is not True for lid in LINK_IDS
            ):
                reasons.append("核算时并非双路在线")
            for lid in LINK_IDS:
                if not self.links[lid].up:
                    reasons.append(f"链路 {lid} 当前已断开")

            basis_queues = basis.get("inflight_seqs")
            if not isinstance(basis_queues, dict):
                basis_queues = {}
            for lid in LINK_IDS:
                basis_q = basis_queues.get(lid, [])
                if not isinstance(basis_q, list) or basis_q != list(
                    self._inflight_seqs(lid)
                ):
                    reasons.append(f"链路 {lid} 的在途队列与核算时不同")
            if basis.get("data_ack_pieces") != self.rcv_next:
                reasons.append("数据级确认进度与核算时不同")
            basis_cache = basis.get("cache_seqs", [])
            if not isinstance(basis_cache, list) or basis_cache != list(
                self.cache.keys()
            ):
                reasons.append("已缓存片段与核算时不同")

            required = plan.get("required_cap")
            if isinstance(required, bool):
                reasons.append("核算结果不是有效的非负整数片数")
                required_int = -1
            else:
                try:
                    required_int = int(required)
                except (TypeError, ValueError):
                    required_int = -1
            if required_int < 0 or required_int != required:
                reasons.append("核算结果不是有效的非负整数片数")
            elif not MIN_CACHE_LIMIT <= required_int <= MAX_CACHE_LIMIT:
                reasons.append(
                    f"核算结果 {required_int} 片超出允许范围 "
                    f"{MIN_CACHE_LIMIT}–{MAX_CACHE_LIMIT} 片"
                )

            # Re-derive the answer from the live state as a final guard.
            try:
                live = self.plan_inflight_release()
            except DrillError as exc:
                live = None
                reasons.append(f"当前状态已无法重新核算：{exc.message}")
            if live is not None and live["required_cap"] != required_int:
                reasons.append("按当前状态重新核算的结果与提交值不同")

            if reasons:
                self._log(
                    "plan",
                    "拒绝套用缓存核算：" + "；".join(reasons) + "；保留原上限 "
                    f"{self.cache_cap} 片",
                    level="warn",
                )
                raise DrillError(
                    "无法套用核算结果，已保留原缓存上限：" + "；".join(reasons), 409
                )

            old_cap = self.cache_cap
            self.cache_cap = required_int
            self._log(
                "plan",
                f"套用双路在途核算：缓存上限 {old_cap} → {self.cache_cap} 片"
                f"（第 {self.round_no} 轮）",
                level="good",
            )
            return self.snapshot()

    def download_bytes(self) -> bytes:
        with self._lock:
            if not self.complete:
                raise DrillError("文件尚未完整拼出，不能下载", 409)
            result = b"".join(self.chunks)
            if len(result) != self.file_size or hashlib.sha256(result).digest() != bytes.fromhex(self.sha256):
                raise DrillError("接收端数据一致性校验失败", 500)
            return result

    # ---------------------------------------------------------------- reports
    @property
    def complete(self) -> bool:
        return self.rcv_next == self.piece_count

    def _piece_state(self, piece: Piece) -> str:
        if piece.end <= self.data_ack:
            return "acked"
        if piece.seq in self.cache:
            return "cached"
        if any(a.seq == piece.seq for a in self.links["A"].inflight) or any(
            a.seq == piece.seq for a in self.links["B"].inflight
        ):
            return "inflight"
        if piece.sends == 0:
            return "unsent"
        if piece.subflow_acks > 0:
            return "rejected"
        return "sent"

    def snapshot(self) -> dict:
        with self._lock:
            retained = [p for p in self.pieces if p.sends > 0 and p.end > self.data_ack]
            subflow_acked_retained = [p for p in retained if p.subflow_acks > 0]
            unsent = [p for p in self.pieces if p.sends == 0]
            inflight_total = sum(len(st.inflight) for st in self.links.values())
            pieces = []
            for p in self.pieces:
                pieces.append(
                    {
                        "seq": p.seq,
                        "start": p.start,
                        "end": p.end,
                        "size": len(p.data),
                        "sends": p.sends,
                        "subflow_acks": p.subflow_acks,
                        "ack_links": dict(p.ack_links),
                        "last_link": p.last_link,
                        "state": self._piece_state(p),
                    }
                )
            link_reports = {}
            for lid, st in self.links.items():
                link_reports[lid] = {
                    "up": st.up,
                    "inflight_seqs": [a.seq for a in st.inflight],
                    "inflight_count": len(st.inflight),
                    "delivered": st.delivered,
                    "bytes_delivered": st.bytes_delivered,
                    "highest_seq": st.highest_seq,
                    "duplicate_arrivals": st.duplicate_arrivals,
                }
            return {
                "session": {
                    "id": self.id,
                    "round_no": self.round_no,
                    "file_name": self.file_name,
                    "file_size": self.file_size,
                    "sha256": self.sha256,
                    "piece_size": self.piece_size,
                    "piece_count": self.piece_count,
                    "cache_cap": self.cache_cap,
                    "created_at": self.created_at,
                    "completed_at": self.completed_at,
                    "complete": self.complete,
                },
                "ack": {
                    "data_ack_bytes": self.data_ack,
                    "data_ack_pieces": self.rcv_next,
                    "data_ack_percent": round(100.0 * self.data_ack / self.file_size, 1),
                    "links": link_reports,
                },
                "receiver": {
                    "rcv_next": self.rcv_next,
                    "cache_count": len(self.cache),
                    "cache_cap": self.cache_cap,
                    "cache_seqs": list(self.cache.keys()),
                    "cache_rejected": self.cache_rejected,
                    "duplicates_ignored": self.duplicates_ignored,
                    "arrivals": self.arrivals,
                },
                "sender": {
                    "retained_count": len(retained),
                    "retained_seqs": [p.seq for p in retained],
                    "retained_subflow_acked_count": len(subflow_acked_retained),
                    "retained_subflow_acked_seqs": [
                        p.seq for p in subflow_acked_retained
                    ],
                    "released_count": sum(
                        1 for p in self.pieces if p.end <= self.data_ack
                    ),
                    "unsent_count": len(unsent),
                    "unsent_seqs": [p.seq for p in unsent],
                    "inflight_total": inflight_total,
                },
                "pieces": pieces,
                "events": list(self.events)[:120],
            }


class DrillStore:
    """Holds the single in-memory drill session used by the web UI."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._session: Optional[DrillSession] = None
        self._round = 0

    def create(self, file_name: str, data: bytes, cache_cap: int = 8,
               piece_size: int = DEFAULT_PIECE_SIZE) -> DrillSession:
        with self._lock:
            self._round += 1
            session = DrillSession(
                file_name, data, cache_cap, piece_size, round_no=self._round
            )
            self._session = session
        return session

    def get(self) -> Optional[DrillSession]:
        with self._lock:
            return self._session

    def require(self) -> DrillSession:
        session = self.get()
        if session is None:
            raise DrillError("尚未创建演练，请先上传文件", 404)
        return session
