// Optional headless UI smoke test (jsdom).
//
//   npm install jsdom@24
//   node scripts/ui_smoke.js http://127.0.0.1:8000
//
// It reloads the real page, drives the drill through the rendered buttons,
// and checks the two-level ACK, cache, retained-fragment and download views.
let JSDOM;
let VirtualConsole;
try {
  ({ JSDOM, VirtualConsole } = require("jsdom"));
} catch (err) {
  console.error("jsdom not installed; run `npm install jsdom@24` first");
  process.exit(2);
}

const BASE = process.argv[2] || "http://127.0.0.1:8000";
let failures = 0;

function assert(cond, label) {
  if (cond) {
    console.log(`[PASS] ${label}`);
  } else {
    console.error(`[FAIL] ${label}`);
    failures += 1;
  }
}

async function main() {
  const payload = Buffer.from("line A and line B share one MPTCP upload\n".repeat(60));
  const fd = new FormData();
  fd.append("file", new Blob([payload]), "demo.txt");
  fd.append("cache_cap", "2");
  fd.append("piece_size", "128");
  const created = await fetch(BASE + "/api/session", { method: "POST", body: fd });
  assert(created.status === 201, "session created over multipart");

  const html = await (await fetch(BASE + "/")).text();
  const vc = new VirtualConsole();
  vc.on("jsdomError", (e) => console.error("jsdomError", e.message));
  const dom = new JSDOM(html, {
    url: BASE + "/",
    runScripts: "dangerously",
    resources: "usable",
    virtualConsole: vc,
    beforeParse(window) {
      window.fetch = (input, init) => {
        const url = typeof input === "string" ? input : input.url;
        return fetch(url.startsWith("http") ? url : BASE + url, init);
      };
    },
  });
  await new Promise((resolve) => {
    if (dom.window.document.readyState === "complete") resolve();
    else dom.window.addEventListener("load", resolve);
  });
  await new Promise((r) => setTimeout(r, 300));

  const doc = dom.window.document;
  const $ = (sel) => doc.querySelector(sel);
  const text = (sel) => ($(sel) ? $(sel).textContent.trim() : "<missing>");
  const count = (sel) => doc.querySelectorAll(sel).length;

  assert(!$("#drill-area").hidden, "drill area visible with session");
  assert(count(".link-card") === 2, "two link cards rendered");
  assert(text("#metric-data-ack").startsWith("0 B"), "DATA ACK starts at 0");
  assert(/缓存 2/.test(text("#session-pill")), "session pill shows cache cap");

  async function click(selector) {
    const node = doc.querySelector(selector);
    if (!node) throw new Error("missing " + selector);
    node.dispatchEvent(new dom.window.MouseEvent("click", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 220));
  }

  const seqInput = $("#dispatch-seq");
  async function dispatchSeq(link, seq) {
    seqInput.value = String(seq);
    await click(`button[data-link="${link}"][data-op="dispatch"]`);
  }

  await dispatchSeq("A", 1);
  await click('button[data-link="A"][data-op="arrive"]');
  await dispatchSeq("A", 2);
  await click('button[data-link="A"][data-op="arrive"]');
  assert(/2 \/ 2 片/.test(text("#metric-cache")), "cache shows 2/2 from UI clicks");
  assert(/^2 片$/.test(text("#metric-retained")), "sender retains both fragments");

  await dispatchSeq("B", 0);
  await click('button[data-link="B"][data-op="arrive"]');
  assert(/^3 \/ \d+ 片连续/.test(text("#metric-data-ack-sub")),
    "DATA ACK drains cached fragments: " + text("#metric-data-ack-sub"));
  assert(/0 \/ 2 片/.test(text("#metric-cache")), "cache drained after gap filled");

  await click('button[data-action="cut-a"]');
  assert(/断开/.test(doc.querySelector(".link-card.down .link-head").textContent),
    "link A card marked down");

  await click('button[data-action="retransmit-both"]');
  await click('button[data-action="arrive-all-up"]');
  await new Promise((r) => setTimeout(r, 300));
  assert(text("#metric-complete").includes("已拼出"), "file complete shown in UI");
  assert(!$("#download-link").classList.contains("disabled"), "download link enabled");

  const state = await (await fetch(BASE + "/api/state")).json();
  assert(state.ok && state.state.ack.data_ack_bytes === payload.length,
    "DATA ACK covers whole file");
  const dl = await fetch(BASE + "/download");
  const bytes = Buffer.from(await dl.arrayBuffer());
  assert(bytes.equals(payload), "downloaded bytes match uploaded file");

  dom.window.close();

  // ------------------------------------------------------------- plan card
  const planPayload = Buffer.from("two-link in-flight release planning\n".repeat(40));
  const planFd = new FormData();
  planFd.append("file", new Blob([planPayload]), "plan.txt");
  planFd.append("cache_cap", "6");
  planFd.append("piece_size", "128");
  assert((await fetch(BASE + "/api/session", { method: "POST", body: planFd })).status === 201,
    "planning session created");

  const planHtml = await (await fetch(BASE + "/")).text();
  const planDom = new JSDOM(planHtml, {
    url: BASE + "/",
    runScripts: "dangerously",
    resources: "usable",
    virtualConsole: new VirtualConsole(),
    beforeParse(window) {
      window.fetch = (input, init) => {
        const url = typeof input === "string" ? input : input.url;
        return fetch(url.startsWith("http") ? url : BASE + url, init);
      };
    },
  });
  await new Promise((resolve) => {
    if (planDom.window.document.readyState === "complete") resolve();
    else planDom.window.addEventListener("load", resolve);
  });
  await new Promise((r) => setTimeout(r, 300));
  const pdoc = planDom.window.document;
  const pclick = async (selector) => {
    const node = pdoc.querySelector(selector);
    if (!node) throw new Error("missing " + selector);
    node.dispatchEvent(new planDom.window.MouseEvent("click", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 220));
  };

  assert(pdoc.querySelector("#plan-btn").disabled,
    "plan button disabled while both in-flight queues are empty");
  const pSeqInput = pdoc.querySelector("#dispatch-seq");
  const dispatchPlan = async (link, seq) => {
    pSeqInput.value = String(seq);
    await pclick(`button[data-link="${link}"][data-op="dispatch"]`);
  };
  await dispatchPlan("A", 1);
  await dispatchPlan("A", 4);
  assert(!pdoc.querySelector("#plan-btn").disabled,
    "plan button enabled once the queues hold fragments");
  await dispatchPlan("B", 0);
  await dispatchPlan("B", 2);
  await dispatchPlan("B", 3);

  await pclick("#plan-btn");
  assert(!pdoc.querySelector("#plan-result").hidden, "plan result panel shown");
  const requiredText = pdoc.querySelector("#plan-required").textContent;
  assert(/^\d+ 片$/.test(requiredText), "plan reports a numeric minimum cap: " + requiredText);
  assert(pdoc.querySelectorAll("#plan-order-table tbody tr").length === 5,
    "worst-case order lists every in-flight fragment");
  assert(!pdoc.querySelector("#apply-plan-btn").disabled, "apply button enabled right after planning");
  const pillBefore = pdoc.querySelector("#session-pill").textContent;
  assert(/第 \d+ 轮/.test(pillBefore), "session pill shows the round number: " + pillBefore);

  // Queue changes after planning: applying must be blocked client-side too.
  await dispatchPlan("A", 5);
  assert(pdoc.querySelector("#apply-plan-btn").disabled,
    "apply button disabled once the queues change");
  assert(/重新核算/.test(pdoc.querySelector("#plan-notice").textContent),
    "plan notice asks to recompute: " + pdoc.querySelector("#plan-notice").textContent);

  // Replan and apply; the server is the final guard (already covered in e2e).
  await pclick("#plan-btn");
  assert(!pdoc.querySelector("#apply-plan-btn").disabled, "apply re-enabled after replanning");
  await pclick("#apply-plan-btn");
  assert(pdoc.querySelector("#plan-result").hidden, "plan panel dismissed after applying");
  const afterPill = pdoc.querySelector("#session-pill").textContent;
  assert(/缓存 \d+$/.test(afterPill), "session pill reflects applied cap: " + afterPill);
  planDom.window.close();

  if (failures) {
    console.error(`${failures} UI check(s) failed`);
    process.exit(1);
  }
  console.log("UI smoke test done");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
