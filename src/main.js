// Gamerz — UI checklist + bridge + activity feed.
// Di luar aplikasi (preview browser) tampil data contoh.
const invoke = window.__TAURI__?.core?.invoke;
const $ = (id) => document.getElementById(id);
let state = null;
let busy = false;

const DEMO = {
  ready: false,
  ready_reason: "Tinggal hubungkan Tailscale biar Muse bisa masuk.",
  bridge_on: true,
  bound: ["127.0.0.1:8765"],
  port: 8765,
  token: "contoh-token-tidak-asli-0123456789abcdef",
  magic_dns: null,
  tailnet_ips: [],
  serve_command: "tailscale serve --bg http://127.0.0.1:8765",
  serve_state: "belum",
  serve_detail: "",
  https_url: null,
  last_request_at: null,
  checks: [
    { id: "studio", title: "Roblox Studio terpasang", status: "ok", detail: "/Applications/RobloxStudio.app", action: "open_studio", action_label: "Buka Studio" },
    { id: "studiomcp", title: "StudioMCP ada", status: "ok", detail: "Binary MCP bawaan Studio ketemu.", action: "test_mcp", action_label: "Tes StudioMCP" },
    { id: "mcp_active", title: "Studio jalan + MCP aktif", status: "ok", detail: "StudioMCP sudah pernah menjawab. Beres.", action: "test_mcp", action_label: "Tes StudioMCP" },
    { id: "tailscale", title: "Tailscale terpasang", status: "bad", detail: "Belum ada. Pasang dari tailscale.com/download/mac, gratis.", action: "open_url:https://tailscale.com/download/mac", action_label: "Unduh Tailscale" },
    { id: "tailnet", title: "Tailscale terhubung", status: "warn", detail: "Belum terhubung. Buka Tailscale, login pakai akunmu sendiri, nyalakan sampai status Connected.", action: "open_tailscale", action_label: "Buka Tailscale" },
    { id: "bridge", title: "Bridge Gamerz jalan", status: "ok", detail: "Dengar di 127.0.0.1:8765", action: "toggle_bridge", action_label: "Matikan" },
    { id: "muse", title: "Muse terhubung", status: "warn", detail: "Belum ada request masuk. Ini langkah terakhir, setelah alamat + token dikasih ke Zoe lewat halaman aman.", action: null, action_label: null },
  ],
  activity: [
    { at: Math.floor(Date.now() / 1000) - 120, label: "tools/list", status: "ok", duration_ms: 84, source: "lokal" },
    { at: Math.floor(Date.now() / 1000) - 60, label: "initialize", status: "ok", duration_ms: 210, source: "lokal" },
  ],
};

function toast(msg) {
  const t = $("toast");
  t.textContent = msg;
  t.hidden = false;
  clearTimeout(t._h);
  t._h = setTimeout(() => { t.hidden = true; }, 3500);
}

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function fmtTime(secs) {
  return new Date(secs * 1000).toLocaleTimeString("id-ID", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function render() {
  if (!state) return;
  const banner = $("status-banner");
  banner.className = "banner " + (state.ready ? "ready" : "warn");
  $("status-big").textContent = state.ready ? "Siap" : "Belum siap";
  $("status-reason").textContent = state.ready_reason;
  $("bridge-switch").checked = state.bridge_on;
  $("bridge-label").textContent = state.bridge_on
    ? "nyala · " + state.bound.join(", ")
    : "mati";

  $("checks").innerHTML = state.checks.map((c) => `
    <div class="check">
      <div class="dot ${esc(c.status)}">${c.status === "ok" ? "✓" : c.status === "warn" ? "!" : "✕"}</div>
      <div class="check-body">
        <div class="check-title">${esc(c.title)}</div>
        <div class="check-detail">${esc(c.detail)}</div>
      </div>
      ${c.action ? `<button type="button" data-action="${esc(c.action)}">${esc(c.action_label || "Perbaiki")}</button>` : ""}
    </div>`).join("");
  for (const btn of document.querySelectorAll("[data-action]")) {
    btn.addEventListener("click", () => runAction(btn.dataset.action));
  }

  $("magic-dns").textContent = state.https_url
    ? state.https_url
    : state.magic_dns
      ? `https://${state.magic_dns} (HTTPS lagi diaktifkan otomatis…)`
      : "belum terdeteksi — hubungkan Tailscale dulu";
  $("serve-cmd").textContent = state.serve_command;
  $("token").textContent = state.token;

  $("activity").innerHTML = state.activity.length
    ? state.activity.map((a) => `
      <div class="act-row">
        <span class="act-time">${fmtTime(a.at)}</span>
        <span class="act-label">${esc(a.label)} <span class="hint">(${esc(a.source)})</span></span>
        <span class="act-status ${esc(a.status)}">${esc(a.status)}</span>
        <span class="act-dur">${a.duration_ms} ms</span>
      </div>`).join("")
    : '<p class="hint">Belum ada aktivitas.</p>';
}

async function refresh() {
  if (!invoke) { state = DEMO; render(); return; }
  try {
    state = await invoke("get_state");
    render();
  } catch (e) {
    toast("Gagal cek status: " + e);
  }
}

async function runAction(action) {
  if (busy) return;
  if (action === "test_mcp") return testMcp();
  if (action === "enable_serve") return $("enable-serve").click();
  if (action === "toggle_bridge") {
    if (!invoke) return toast("Ini preview, saklarnya contoh saja.");
    busy = true;
    try {
      state = await invoke("set_bridge", { on: !state.bridge_on });
      render();
    } catch (e) { toast(String(e)); }
    busy = false;
    return;
  }
  if (!invoke) return toast("Ini preview, tombolnya contoh saja.");
  try {
    toast(await invoke("do_action", { action }));
    setTimeout(refresh, 1500);
  } catch (e) { toast(String(e)); }
}

async function testMcp() {
  const box = $("test-result");
  box.hidden = false;
  box.className = "result";
  if (!invoke) {
    box.className = "result ok";
    box.innerHTML = "Beres! StudioMCP jalan, ada 12 tool. <span class='hint'>(contoh tampilan preview)</span>" +
      "<div class='tools'>run_code · insert_model · get_studio_state · …</div>";
    return;
  }
  box.textContent = "Lagi manggil StudioMCP… (maks ~20 detik)";
  $("test-mcp").disabled = true;
  try {
    const r = await invoke("test_studio_mcp");
    box.className = "result " + (r.ok ? "ok" : "bad");
    box.innerHTML = esc(r.message) +
      (r.tools.length ? `<div class="tools">${r.tools.map(esc).join(" · ")}</div>` : "");
  } catch (e) {
    box.className = "result bad";
    box.textContent = String(e);
  }
  $("test-mcp").disabled = false;
  refresh();
}

async function copyText(text, label) {
  try {
    await navigator.clipboard.writeText(text);
    toast(label + " tersalin.");
  } catch {
    toast("Gagal salin otomatis, salin manual ya.");
  }
}

$("recheck").addEventListener("click", refresh);
$("test-mcp").addEventListener("click", testMcp);
$("bridge-switch").addEventListener("change", (e) => {
  if (!invoke) { toast("Ini preview, saklarnya contoh saja."); e.target.checked = state.bridge_on; return; }
  invoke("set_bridge", { on: e.target.checked })
    .then((s) => { state = s; render(); })
    .catch((err) => { toast(String(err)); refresh(); });
});
$("copy-dns").addEventListener("click", () => {
  if (state?.https_url) copyText(state.https_url, "Alamat HTTPS");
  else if (state?.magic_dns) copyText(`https://${state.magic_dns}`, "Alamat");
  else toast("Alamat belum ada, hubungkan Tailscale dulu.");
});
$("copy-serve").addEventListener("click", () => copyText(state?.serve_command || "", "Perintah"));
$("copy-token").addEventListener("click", () => copyText(state?.token || "", "Token"));
$("regen-token").addEventListener("click", async () => {
  if (!invoke) return toast("Ini preview.");
  if (!confirm("Buat token baru? Token lama langsung tidak berlaku, Muse harus dikasih token baru lewat halaman aman.")) return;
  state.token = await invoke("regenerate_token");
  render();
  toast("Token baru dibuat.");
});
$("enable-serve").addEventListener("click", async () => {
  const box = $("serve-result");
  box.hidden = false;
  if (!invoke) { box.className = "result"; box.textContent = "Ini preview."; return; }
  box.className = "result";
  box.textContent = "Lagi aktifkan serve…";
  try {
    box.className = "result ok";
    box.textContent = await invoke("enable_serve");
  } catch (e) {
    box.className = "result bad";
    box.textContent = String(e);
  }
  refresh();
});

refresh();
setInterval(refresh, 5000);
