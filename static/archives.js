// 告警档案页：轮询 /api/dossiers，展示每份档案的判定样本与可复算计数。
const $ = (id) => document.getElementById(id);

const STATUS_META = {
  active: { text: "告警持续中", cls: "alarm" },
  resolved: { text: "已解除", cls: "ok" },
  interrupted: { text: "已中断（重置/重启）", cls: "pending" },
};

function pct(x) {
  return (x * 100).toFixed(2) + "%";
}

function pairBlock(title, pair, tone) {
  if (!pair) {
    return `<div class="pair-box ${tone}"><h4>${title}</h4>
      <p class="muted small">无（档案在该阶段未产生判定）</p></div>`;
  }
  const a = pair.first_scrape;
  const b = pair.second_scrape;
  return `
  <div class="pair-box ${tone}">
    <h4>${title} <span class="muted small">判定时刻 ${pair.decided_at} · 轮次 ${pair.round_id} · 实例 ${pair.instance}</span></h4>
    <table class="pair-table">
      <thead><tr><th>次序</th><th>抓取编号</th><th>轮次</th><th>实例</th>
        <th>累计请求数</th><th>累计失败数</th></tr></thead>
      <tbody>
        <tr><td>第 1 次抓取</td><td>#${a.scrape_id}</td><td>${a.round_id}</td><td>${a.instance}</td>
          <td>${a.requests_total}</td><td>${a.failures_total}</td></tr>
        <tr><td>第 2 次抓取</td><td>#${b.scrape_id}</td><td>${b.round_id}</td><td>${b.instance}</td>
          <td>${b.requests_total}</td><td>${b.failures_total}</td></tr>
      </tbody>
    </table>
    <p class="small">增量：Δ请求 = ${b.requests_total} - ${a.requests_total} =
      <strong>${pair.delta_requests}</strong>，
      Δ失败 = ${b.failures_total} - ${a.failures_total} =
      <strong>${pair.delta_failures}</strong>，
      复算错误率 = ${pair.delta_failures} / ${pair.delta_requests} =
      <strong>${pct(pair.error_rate)}</strong>
      <span class="muted">（直接用档案内累计计数复算，不依赖近期抓取记录）</span></p>
  </div>`;
}

function dossierCard(d) {
  const meta = STATUS_META[d.status] || { text: d.status, cls: "pending" };
  const cont = d.continuations || [];
  const contHtml = cont.length
    ? cont.map((p, i) => pairBlock(`持续判定 ${i + 1}（沿用本档案）`, p, "cont")).join("")
    : `<p class="muted small">无持续判定（告警未跨越后续判定样本）</p>`;
  return `
  <article class="dossier ${d.status}">
    <header class="dossier-head">
      <h3>档案 #${d.id} <span class="dossier-tag ${meta.cls}">${meta.text}</span></h3>
      <div class="muted small">
        所属演练 run #${d.run_id} ｜ 建档（首次告警判定）：${d.started_at}
        ｜ 告警时轮次 ${d.alarm_round_id} · 实例 ${d.alarm_instance}
        ${d.ended_at ? `｜ 结束：${d.ended_at}（${d.end_reason}）` : ""}
      </div>
    </header>
    ${pairBlock("告警判定采用的两次抓取", d.alarm_pair, "alarm")}
    <h4 class="cont-title">换实例 / 持续告警记录（${cont.length} 笔，均沿用本档案）</h4>
    ${contHtml}
    ${pairBlock("解除判定采用的两次抓取", d.resolve_pair, "ok")}
  </article>`;
}

async function refresh() {
  let data;
  try {
    data = await (await fetch("/api/dossiers")).json();
  } catch (err) {
    console.error(err);
    return;
  }
  $("data-dir").textContent = data.data_dir;
  $("run-id").textContent = data.current_run_id;

  const banner = $("archive-banner");
  if (data.archive_error) {
    banner.hidden = false;
    banner.textContent = `⚠ 存档错误：${data.archive_error}（下列为当前已读到的档案，实时告警结果见实时演练页）`;
  } else {
    banner.hidden = true;
    banner.textContent = "";
  }

  const wrap = $("dossier-list");
  if (!data.dossiers.length) {
    wrap.innerHTML = `<p class="muted">暂无告警档案。产生一次错误率 &gt; 5% 的判定后会自动建档。</p>`;
    return;
  }
  wrap.innerHTML = data.dossiers.map(dossierCard).join("");
}

setInterval(refresh, 3000);
refresh();
