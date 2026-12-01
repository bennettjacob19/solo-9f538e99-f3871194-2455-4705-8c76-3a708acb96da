(function () {
  "use strict";

  const initialEl = document.getElementById("initial-state");
  let state = null;
  try {
    const raw = initialEl && initialEl.textContent.trim();
    state = raw && raw !== "null" ? JSON.parse(raw) : null;
  } catch (err) {
    console.error("bad initial state", err);
  }

  const el = (id) => document.getElementById(id);
  const fmtBytes = (n) => {
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
    return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
  };

  let busy = false;
  let toastTimer = null;
  let lastPlan = null;
  let lastPlanStateKey = null;

  function toast(message, level) {
    const node = el("toast");
    node.textContent = message;
    node.className = `toast show ${level || ""}`.trim();
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      node.className = "toast";
    }, 3200);
  }

  async function api(path, options) {
    const res = await fetch(path, Object.assign({
      headers: { "Content-Type": "application/json" },
    }, options));
    let payload = null;
    try {
      payload = await res.json();
    } catch (err) {
      payload = null;
    }
    if (!res.ok || !payload || payload.ok === false) {
      const message = (payload && payload.error) || `请求失败 (${res.status})`;
      throw new Error(message);
    }
    return payload;
  }

  async function action(fn, okMessage) {
    if (busy) return;
    busy = true;
    document.body.classList.add("busy");
    try {
      const payload = await fn();
      if (payload && payload.state) render(payload.state);
      if (okMessage) toast(okMessage, "good");
    } catch (err) {
      toast(err.message, "bad");
    } finally {
      busy = false;
      document.body.classList.remove("busy");
    }
  }

  function post(path, body) {
    return api(path, { method: "POST", body: JSON.stringify(body || {}) });
  }

  // ------------------------------------------------------------- rendering
  function render(next) {
    state = next;
    if (!state || !state.session) {
      el("drill-area").hidden = true;
      el("plan-card").hidden = true;
      el("pieces-card").hidden = true;
      el("events-card").hidden = true;
      el("session-pill").textContent = "无会话";
      el("conn-pill").textContent = "未开始";
      el("conn-pill").className = "pill";
      return;
    }
    el("drill-area").hidden = false;
    el("plan-card").hidden = false;
    el("pieces-card").hidden = false;
    el("events-card").hidden = false;

    const s = state.session;
    const ack = state.ack;
    const rcv = state.receiver;
    const snd = state.sender;

    el("session-pill").textContent =
      `第 ${s.round_no} 轮 · ${s.file_name} · ${s.piece_count} 片 × ${fmtBytes(s.piece_size)} · 缓存 ${s.cache_cap}`;
    const lost = ["A", "B"].filter((l) => !state.ack.links[l].up);
    const conn = el("conn-pill");
    if (s.complete) {
      conn.textContent = "已完成";
      conn.className = "pill good";
    } else if (lost.length) {
      conn.textContent = `链路 ${lost.join("/")} 已断开`;
      conn.className = "pill bad";
    } else {
      conn.textContent = "进行中";
      conn.className = "pill warn";
    }

    el("overview-hint").textContent =
      `数据级确认按连续字节推进；子流确认只代表单链到达。`;

    el("metric-data-ack").textContent =
      `${fmtBytes(ack.data_ack_bytes)} / ${fmtBytes(s.file_size)}`;
    el("metric-data-ack-sub").textContent =
      `${ack.data_ack_pieces} / ${s.piece_count} 片连续 · ${ack.data_ack_percent}%`;

    let subflowTotalA = 0;
    let subflowTotalB = 0;
    state.pieces.forEach((p) => {
      subflowTotalA += p.ack_links.A || 0;
      subflowTotalB += p.ack_links.B || 0;
    });
    el("metric-subflow").textContent = `A ${subflowTotalA} · B ${subflowTotalB}`;

    el("metric-retained").textContent = `${snd.retained_count} 片`;
    el("metric-retained-sub").textContent =
      `其中子流已确认 ${snd.retained_subflow_acked_count} 片 · 未发送 ${snd.unsent_count} 片`;

    el("metric-cache").textContent = `${rcv.cache_count} / ${rcv.cache_cap} 片`;
    el("metric-cache-sub").textContent =
      `拒绝 ${rcv.cache_rejected} · 重复丢弃 ${rcv.duplicates_ignored}`;

    const pct = Math.max(0, Math.min(100, ack.data_ack_percent));
    el("progress-bar").style.width = `${pct}%`;

    el("metric-complete").textContent = s.complete
      ? `已拼出 ${fmtBytes(s.file_size)}（SHA-256 ${s.sha256.slice(0, 12)}…）`
      : "未完成";
    const dl = el("download-link");
    if (s.complete) {
      dl.href = "/download";
      dl.classList.remove("disabled");
      dl.removeAttribute("aria-disabled");
    } else {
      dl.href = "#";
      dl.classList.add("disabled");
      dl.setAttribute("aria-disabled", "true");
    }

    renderLinks(state);
    renderPieces(state);
    renderRetained(state);
    renderCache(state);
    renderEvents(state);
    syncPlanWithState(state);
  }

  // ------------------------------------------------- in-flight release plan
  function stateFingerprint(current) {
    return JSON.stringify({
      round_no: current.session.round_no,
      id: current.session.id,
      up: ["A", "B"].map((l) => current.ack.links[l].up),
      inflight: ["A", "B"].map((l) => current.ack.links[l].inflight_seqs),
      rcv_next: current.receiver.rcv_next,
      cache: current.receiver.cache_seqs,
    });
  }

  function syncPlanWithState(current) {
    const applyBtn = el("apply-plan-btn");
    const planBtn = el("plan-btn");
    const bothUp = ["A", "B"].every((l) => current.ack.links[l].up);
    const hasInflight = ["A", "B"].some((l) => current.ack.links[l].inflight_count > 0);
    planBtn.disabled = !bothUp || !hasInflight;
    if (!lastPlan) {
      applyBtn.disabled = true;
      return;
    }
    const key = stateFingerprint(current);
    if (key !== lastPlanStateKey) {
      applyBtn.disabled = true;
      el("plan-notice").textContent =
        "状态已相对核算时发生变化，请重新核算后再套用（原缓存上限保持不变）。";
      el("plan-notice").className = "notice small";
    } else {
      applyBtn.disabled = false;
    }
  }

  function renderPlan(plan, current) {
    lastPlan = plan;
    lastPlanStateKey = stateFingerprint(current);
    el("plan-result").hidden = false;
    el("plan-required").textContent = `${plan.required_cap} 片`;
    el("plan-required-sub").textContent =
      `峰值缓存占用 ${plan.peak_cache_count} 片 · 当前上限 ${current.session.cache_cap} 片`;
    el("plan-initial").textContent = `${plan.initial_cache_count} 片`;
    const basis = plan.basis;
    el("plan-basis-sub").textContent =
      `第 ${basis.round_no} 轮 · 连续 ${basis.data_ack_pieces} 片 · ` +
      `A 在途 ${basis.inflight_seqs.A.length} · B 在途 ${basis.inflight_seqs.B.length}`;

    const tbody = el("plan-order-table").querySelector("tbody");
    tbody.innerHTML = "";
    const roleText = {
      gap: "补缺口，推进数据级确认",
      cached: "乱序，先入缓存",
      duplicate: "重复到达，直接丢弃",
    };
    plan.arrival_order.forEach((step, i) => {
      const tr = document.createElement("tr");
      const effect = (plan.steps && plan.steps[i] && plan.steps[i].effect) || "";
      const role = roleText[effect] || (step.fills_gap ? roleText.gap : roleText.cached);
      tr.innerHTML =
        `<td>${i + 1}</td><td>${step.link}</td><td>#${step.seq}</td><td>${role}</td>`;
      tbody.appendChild(tr);
    });
    const withinRange = plan.required_cap <= Number(document.getElementById("cache-cap").max);
    el("plan-notice").textContent = withinRange
      ? "核算完成：可直接套用，或按这条顺序手动放行验证峰值占用。"
      : `核算结果超出允许范围，无法套用（原上限 ${current.session.cache_cap} 片保持不变）。`;
    el("plan-notice").className = "notice small";
    syncPlanWithState(current);
  }

  el("plan-btn").addEventListener("click", () => {
    return action(async () => {
      const res = await post("/api/plan_inflight_release", {});
      renderPlan(res.plan, res.state);
      return null;
    }, "已完成双路在途放行核算");
  });

  el("apply-plan-btn").addEventListener("click", () => {
    if (!lastPlan) return;
    return action(async () => {
      const res = await post("/api/apply_cache_plan", { plan: lastPlan });
      // Only clear the plan after the server actually accepted it.
      lastPlan = null;
      lastPlanStateKey = null;
      el("plan-result").hidden = true;
      el("apply-plan-btn").disabled = true;
      if (res.state) render(res.state);
      return null;
    }, "已将核算结果设为本轮缓存上限");
  });

  function renderLinks(current) {
    const grid = el("link-grid");
    grid.innerHTML = "";
    ["A", "B"].forEach((lid) => {
      const info = current.ack.links[lid];
      const card = document.createElement("div");
      card.className = `link-card ${info.up ? "up" : "down"}`;
      const inflightText = info.inflight_count
        ? info.inflight_seqs.map((n) => `#${n}`).join(" ")
        : "空";
      card.innerHTML = `
        <div class="link-head">
          <span class="link-name">链路 ${lid}</span>
          <span class="pill ${info.up ? "good" : "bad"}">${info.up ? "在线" : "断开"}</span>
        </div>
        <dl class="link-stats">
          <div><dt>在途</dt><dd>${info.inflight_count} 片</dd></div>
          <div><dt>到达</dt><dd>${info.delivered} 次</dd></div>
          <div><dt>最高片号</dt><dd>${info.highest_seq === null ? "—" : "#" + info.highest_seq}</dd></div>
          <div><dt>重复到达</dt><dd>${info.duplicate_arrivals}</dd></div>
        </dl>
        <p class="inflight-list" title="在途片段">在途：${inflightText}</p>
        <div class="link-buttons">
          <button type="button" class="ghost" data-link="${lid}" data-op="dispatch">投递一片</button>
          <button type="button" class="ghost" data-link="${lid}" data-op="arrive">到达一片</button>
          <button type="button" class="ghost" data-link="${lid}" data-op="arrive-all">全部到达</button>
          <button type="button" class="ghost" data-link="${lid}" data-op="retransmit">补送未确认</button>
          <button type="button" class="ghost ${info.up ? "danger-ghost" : ""}" data-link="${lid}" data-op="toggle">${info.up ? "断开" : "恢复"}</button>
          ${info.up ? "" : `<button type="button" class="ghost warn-ghost" data-link="${lid}" data-op="release">迟到放行在途</button>`}
        </div>`;
      grid.appendChild(card);
    });
  }

  function renderPieces(current) {
    const grid = el("piece-grid");
    grid.innerHTML = "";
    const total = current.pieces.length;
    grid.style.setProperty("--cols", total > 64 ? "16" : total > 24 ? "12" : "8");
    current.pieces.forEach((p) => {
      const cell = document.createElement("button");
      cell.type = "button";
      cell.className = `piece state-${p.state}`;
      cell.dataset.seq = String(p.seq);
      let title = `片段 #${p.seq} · 字节 ${p.start}–${p.end - 1}（${fmtBytes(p.size)}）\n状态：${stateLabel(p.state)}\n发送 ${p.sends} 次`;
      if (p.subflow_acks) {
        title += `\n子流确认：A ${p.ack_links.A || 0} · B ${p.ack_links.B || 0}`;
      }
      if (p.last_link) title += `\n最近链路：${p.last_link}`;
      cell.title = title;
      cell.innerHTML = `<span class="seq">${p.seq}</span>`;
      grid.appendChild(cell);
    });
    el("retained-tag").textContent = String(current.sender.retained_count);
    el("cache-tag").textContent = `${current.receiver.cache_count}/${current.receiver.cache_cap}`;
  }

  function stateLabel(name) {
    return {
      acked: "数据级已确认",
      cached: "乱序缓存",
      inflight: "在途",
      sent: "已发送未确认",
      rejected: "被缓存上限拒绝",
      unsent: "未发送",
    }[name] || name;
  }

  function renderRetained(current) {
    const tbody = el("retained-table").querySelector("tbody");
    tbody.innerHTML = "";
    const retained = current.pieces.filter(
      (p) => p.sends > 0 && p.state !== "acked"
    );
    if (!retained.length) {
      tbody.innerHTML = `<tr><td colspan="5" class="empty">没有保留片段：发送端已全部被数据级确认释放</td></tr>`;
      return;
    }
    retained.forEach((p) => {
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>#${p.seq}</td>
        <td>${p.start}–${p.end - 1}</td>
        <td>${p.sends}</td>
        <td>A ${p.ack_links.A || 0} · B ${p.ack_links.B || 0}</td>
        <td><span class="state-chip state-${p.state}">${stateLabel(p.state)}</span></td>`;
      tbody.appendChild(tr);
    });
  }

  function renderCache(current) {
    const tbody = el("cache-table").querySelector("tbody");
    tbody.innerHTML = "";
    const bySeq = new Map(current.pieces.map((p) => [p.seq, p]));
    const cacheSeqs = current.receiver.cache_seqs;
    if (!cacheSeqs.length) {
      tbody.innerHTML = `<tr><td colspan="3" class="empty">乱序缓存为空（${current.receiver.cache_count}/${current.receiver.cache_cap}）</td></tr>`;
      return;
    }
    cacheSeqs.forEach((seq) => {
      const p = bySeq.get(seq);
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>#${seq}</td>
        <td>${p ? `${p.start}–${p.end - 1}` : "—"}</td>
        <td>缺少 #${current.receiver.rcv_next} 及之前的连续片</td>`;
      tbody.appendChild(tr);
    });
  }

  function renderEvents(current) {
    const list = el("event-list");
    list.innerHTML = "";
    current.events.forEach((ev) => {
      const li = document.createElement("li");
      li.className = `event level-${ev.level}`;
      const time = ev.at.slice(11, 23);
      li.innerHTML = `
        <span class="ev-time">${time}</span>
        <span class="ev-kind">${ev.kind}</span>
        <span class="ev-msg"></span>`;
      li.querySelector(".ev-msg").textContent = ev.message;
      list.appendChild(li);
    });
  }

  // --------------------------------------------------------------- actions
  async function dispatchOne(link, seq) {
    const body = { link };
    if (seq !== null && seq !== undefined && seq !== "") body.seq = Number(seq);
    return post("/api/dispatch", body);
  }

  async function arriveOne(link) {
    return post("/api/arrive", { link });
  }

  async function handleOp(link, op) {
    const info = state.ack.links[link];
    if (op === "dispatch") {
      const raw = el("dispatch-seq").value.trim();
      return action(() => dispatchOne(link, raw), "已投递到链路 " + link);
    }
    if (op === "arrive") {
      return action(() => arriveOne(link), "链路 " + link + " 一片到达");
    }
    if (op === "arrive-all") {
      return action(() => post("/api/arrive_all", { link }), "链路 " + link + " 全部到达");
    }
    if (op === "retransmit") {
      return action(() => post("/api/retransmit", { link }), "链路 " + link + " 已补送");
    }    if (op === "release") {
      return action(
        () => post("/api/release_inflight", { link }),
        "已放行断链前的在途片段（迟到到达）"
      );
    }
    if (op === "toggle") {
      return action(
        () => post("/api/link", { link, up: !info.up }),
        info.up ? "链路 " + link + " 已断开" : "链路 " + link + " 已恢复"
      );
    }
  }

  el("link-grid").addEventListener("click", (event) => {
    const btn = event.target.closest("button[data-op]");
    if (!btn) return;
    handleOp(btn.dataset.link, btn.dataset.op);
  });

  el("piece-grid").addEventListener("click", (event) => {
    const cell = event.target.closest(".piece");
    if (!cell) return;
    el("dispatch-seq").value = cell.dataset.seq;
    toast(`已选中片段 #${cell.dataset.seq}，可投递到任一链路`, "");
  });

  document.querySelector(".quick-buttons").addEventListener("click", async (event) => {
    const btn = event.target.closest("button[data-action]");
    if (!btn) return;
    const act = btn.dataset.action;
    if (act === "cut-a" || act === "cut-b") {
      const link = act.endsWith("a") ? "A" : "B";
      return action(() => post("/api/link", { link, up: false }), "链路 " + link + " 已断开");
    }
    if (act === "retransmit-both") {
      return action(async () => {
        const up = ["A", "B"].filter((l) => state.ack.links[l].up);
        if (!up.length) throw new Error("两条链路都已断开");
        const res = await post("/api/retransmit", { link: "both" });
        const inflight = ["A", "B"]
          .map((l) => `${l} ${res.state.ack.links[l].inflight_count}`)
          .join(" · ");
        render(res.state);
        toast(`已按轮转补送未确认片段（在途 ${inflight}）`, "good");
        return null;
      });
    }
    if (act === "arrive-all-up") {
      return action(async () => {
        const up = ["A", "B"].filter((l) => state.ack.links[l].up);
        if (!up.length) throw new Error("两条链路都已断开");
        let last = null;
        let arrived = 0;
        for (const l of up) {
          try {
            const before = state.ack.links[l].inflight_count;
            const res = await post("/api/arrive_all", { link: l });
            last = res;
            arrived += before;
          } catch (err) {
            if (!/没有在途片段/.test(err.message)) throw err;
          }
        }
        if (!last) throw new Error("在线链路没有在途片段");
        if (last && last.state) render(last.state);
        toast(`在线链路在途片段已全部到达（${arrived} 片）`, "good");
        return null;
      });
    }
    if (act === "arrive-latest") {
      return action(async () => {
        let last = null;
        let arrived = 0;
        for (const l of ["A", "B"]) {
          if (!state.ack.links[l].up) continue;
          try {
            last = await post("/api/arrive", { link: l });
            arrived += 1;
          } catch (err) {
            if (!/没有在途片段/.test(err.message)) throw err;
          }
        }
        if (!last) throw new Error("两条在线链路都没有在途片段");
        if (last && last.state) render(last.state);
        toast(`两条在线链路各到达 1 片（共 ${arrived} 片）`, "good");
        return null;
      });
    }
  });

  el("create-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const file = el("file-input").files[0];
    if (!file) {
      toast("请选择一个小文件", "bad");
      return;
    }
    const form = new FormData();
    form.append("file", file);
    form.append("cache_cap", el("cache-cap").value);
    const pieceSize = el("piece-size").value.trim();
    if (pieceSize) form.append("piece_size", pieceSize);
    const btn = el("create-btn");
    btn.disabled = true;
    try {
      const res = await fetch("/api/session", { method: "POST", body: form });
      let payload = null;
      try {
        payload = await res.json();
      } catch (err) {
        payload = null;
      }
      if (!res.ok || !payload || payload.ok === false) {
        throw new Error((payload && payload.error) || `上传失败 (${res.status})`);
      }
      render(payload.state);
      toast("演练已建立，开始逐片投递", "good");
      el("setup-notice").textContent =
        `已建立：${payload.state.session.piece_count} 片，缓存上限 ${payload.state.session.cache_cap} 片。`;
    } catch (err) {
      toast(err.message, "bad");
    } finally {
      btn.disabled = false;
    }
  });

  if (state) render(state);
})();
