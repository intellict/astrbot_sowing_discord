const bridge = window.AstrBotPluginView;

const $ = (id) => document.getElementById(id);
let currentGroup = "";
let refreshTimer = null;

function fmtTime(ts) {
  if (!ts) return "—";
  const d = new Date(ts * 1000);
  const p = (n) => String(n).padStart(2, "0");
  return `${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

function toast(msg, isErr) {
  const el = $("toast");
  el.textContent = msg;
  el.className = "toast show" + (isErr ? " err" : "");
  setTimeout(() => { el.className = "toast" + (isErr ? " err" : ""); }, 2600);
}

function statusOf(src, now) {
  if (!src.enabled) return ["已停用", "warn"];
  if (src.backoff_until && src.backoff_until > now) return [`退避中 ${fmtTime(src.backoff_until)}`, "warn"];
  if (src.fail_count > 0) return [`失败 ${src.fail_count} 次`, "bad"];
  return ["正常", "ok"];
}

function render(data) {
  const now = data.server_time || Math.floor(Date.now() / 1000);

  const sel = $("group");
  const prev = currentGroup || data.group;
  sel.innerHTML = "";
  (data.groups || []).forEach((g) => {
    const opt = document.createElement("option");
    opt.value = g.umo;
    opt.textContent = g.label;
    sel.appendChild(opt);
  });
  if (prev) sel.value = prev;
  currentGroup = sel.value;

  $("interval").value = data.interval_sec;
  $("sub").textContent = `只读统计 · 群 ${data.group || "（未配置目标群）"} · 更新于 ${fmtTime(now)}`;

  const t = data.totals || {};
  $("cards").innerHTML = [
    ["缓存条数", t.cached || 0],
    ["当前群未搬", t.unsent || 0],
    ["当前群已搬", t.sent || 0],
    ["坏图跳过", t.bad || 0],
  ]
    .map(([k, v]) => `<div class="card"><b>${v}</b><span>${k}</span></div>`)
    .join("");

  const rows = data.sources || [];
  $("empty").style.display = rows.length ? "none" : "block";

  const tbody = $("rows");
  tbody.innerHTML = "";
  rows.forEach((src) => {
    const [text, cls] = statusOf(src, now);
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>
        <div class="name"></div>
        <div class="sid"></div>
      </td>
      <td><span class="tag">${src.type}</span></td>
      <td class="num">${src.cached}</td>
      <td class="num">${src.unsent}</td>
      <td class="num">${src.sent}</td>
      <td class="num">${src.bad}</td>
      <td>${fmtTime(src.last_sync_at)}</td>
      <td class="${cls}">${text}</td>
      <td style="text-align:right"><button class="danger" data-sid="${src.source_id}">清空</button></td>
    `;
    tr.querySelector(".name").textContent = src.label || src.source_id;
    tr.querySelector(".sid").textContent = src.source_id;
    tr.querySelector("button").addEventListener("click", () => purge(src));
    tbody.appendChild(tr);
  });

  const orphans = data.orphans || [];
  const box = $("orphan");
  if (orphans.length) {
    const list = orphans.map((o) => `${o.source_id}（${o.cached} 条）`).join("、");
    box.style.display = "block";
    box.textContent = `⚠️ 这些是配置里已经没有、但本地还留着数据的源：${list}。它们仍可能被搬出去，需要的话删配置后清一下数据库。`;
  } else {
    box.style.display = "none";
  }
}

async function load() {
  try {
    const data = await bridge.apiGet("stats", currentGroup ? { group: currentGroup } : {});
    render(data);
  } catch (err) {
    toast(`读取失败：${err && err.message ? err.message : err}`, true);
  }
}

async function purge(src) {
  const msg =
    `确定清空「${src.label || src.source_id}」的本地缓存吗？\n\n` +
    `会删除：${src.cached} 条内容、这个群的 ${src.sent} 条已搬记录、下载过的图片。\n` +
    `不会删除：抓取进度（清完不会立刻重新抓满，等源站有新内容才进来）。\n\n` +
    `⚠️ 删除后不可恢复。`;
  if (!window.confirm(msg)) return;
  try {
    const res = await bridge.apiPost("sources/purge", { source_id: src.source_id });
    toast(`已清空 ${res.items || 0} 条，腾出 ${res.sent_records || 0} 条记录`);
    await load();
  } catch (err) {
    toast(`清空失败：${err && err.message ? err.message : err}`, true);
  }
}

async function saveInterval() {
  const seconds = parseInt($("interval").value, 10);
  if (!Number.isFinite(seconds) || seconds < 60 || seconds > 86400) {
    toast("抓取间隔需在 60 ~ 86400 秒之间", true);
    return;
  }
  try {
    const res = await bridge.apiPost("settings/interval", { seconds });
    toast(res.saved ? "已保存，下一轮立即生效" : "已更新内存设置（配置文件保存失败，重启后可能回滚）");
    await load();
  } catch (err) {
    toast(`保存失败：${err && err.message ? err.message : err}`, true);
  }
}

async function clearBad() {
  if (!window.confirm("解除全部坏条目标记？\n\n之前因图片 404 被跳过的条目会重新进入候选池（图片要是真没了会再被标一次）。")) return;
  try {
    const res = await bridge.apiPost("bad/clear", {});
    toast(`已解除 ${res.removed || 0} 条坏标记`);
    await load();
  } catch (err) {
    toast(`操作失败：${err && err.message ? err.message : err}`, true);
  }
}

async function boot() {
  try {
    await bridge.ready();
  } catch (err) {
    console.warn("bridge.ready failed", err);
  }
  $("group").addEventListener("change", (e) => {
    currentGroup = e.target.value;
    load();
  });
  $("refresh").addEventListener("click", load);
  $("saveInterval").addEventListener("click", saveInterval);
  $("clearBad").addEventListener("click", clearBad);
  await load();
  refreshTimer = setInterval(load, 30000);
  window.addEventListener("beforeunload", () => clearInterval(refreshTimer));
}

boot();
