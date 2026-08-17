import os
import json
import sqlite3
from datetime import datetime, timedelta
from flask import Flask, request, jsonify, g, render_template_string

app = Flask(__name__)
DATABASE = os.environ.get("DATABASE_PATH", "pipeline.db")


# ---------- DB helpers ----------

def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DATABASE)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(e=None):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    db = sqlite3.connect(DATABASE)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS news (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_date  TEXT NOT NULL,
            category    TEXT NOT NULL,
            company     TEXT NOT NULL,
            hq_city     TEXT,
            summary     TEXT,
            industry    TEXT,
            size        TEXT,
            crm_status  TEXT,
            round_info  TEXT,
            url         TEXT,
            created_at  TEXT DEFAULT (datetime('now','localtime'))
        );
        CREATE INDEX IF NOT EXISTS idx_batch_date  ON news(batch_date);
        CREATE INDEX IF NOT EXISTS idx_category    ON news(category);
        CREATE INDEX IF NOT EXISTS idx_industry    ON news(industry);
        CREATE INDEX IF NOT EXISTS idx_crm_status  ON news(crm_status);
        CREATE VIRTUAL TABLE IF NOT EXISTS news_fts
            USING fts5(company, summary, content=news, content_rowid=id);
        CREATE TRIGGER IF NOT EXISTS news_ai AFTER INSERT ON news BEGIN
            INSERT INTO news_fts(rowid, company, summary)
            VALUES (new.id, new.company, new.summary);
        END;
    """)
    db.commit()
    db.close()


# ---------- API: ingest ----------

@app.route("/api/ingest", methods=["POST"])
def ingest():
    secret = os.environ.get("INGEST_SECRET", "")
    if secret and request.headers.get("X-Ingest-Secret") != secret:
        return jsonify({"error": "unauthorized"}), 401

    payload = request.get_json(force=True)
    batch_date = payload.get("batch_date", datetime.now().strftime("%Y-%m-%d"))
    data = payload.get("data", {})

    CATS = ["founded", "funding", "listing", "overseas", "strategic"]
    CAT_CN = {
        "founded": "成立", "funding": "融资",
        "listing": "上市", "overseas": "出海", "strategic": "战略合作"
    }

    db = get_db()
    # deduplicate by url within same batch
    existing = {
        row["url"]
        for row in db.execute(
            "SELECT url FROM news WHERE batch_date = ?", (batch_date,)
        )
    }

    rows, skipped = [], 0
    for cat in CATS:
        for item in data.get(cat, []):
            url = item.get("url", "").strip()
            if url in existing:
                skipped += 1
                continue
            existing.add(url)
            rows.append((
                batch_date,
                CAT_CN[cat],
                item.get("company", ""),
                item.get("hq_city", ""),
                item.get("summary", ""),
                item.get("industry", ""),
                item.get("size", ""),
                item.get("crm_status", ""),
                item.get("round_info", ""),
                url,
            ))

    if rows:
        db.executemany(
            """INSERT INTO news
               (batch_date,category,company,hq_city,summary,industry,size,crm_status,round_info,url)
               VALUES (?,?,?,?,?,?,?,?,?,?)""",
            rows,
        )
        db.commit()

    return jsonify({"inserted": len(rows), "skipped": skipped, "batch_date": batch_date})


# ---------- API: search ----------

@app.route("/api/search", methods=["GET"])
def search():
    q         = request.args.get("q", "").strip()
    category  = request.args.get("category", "")
    industry  = request.args.get("industry", "")
    crm       = request.args.get("crm", "")
    date_from = request.args.get("date_from", "")
    date_to   = request.args.get("date_to", "")
    page      = max(1, int(request.args.get("page", 1)))
    page_size = 30

    db = get_db()
    conditions, params = [], []

    if category:
        conditions.append("n.category = ?")
        params.append(category)
    if industry:
        conditions.append("n.industry = ?")
        params.append(industry)
    if crm:
        conditions.append("n.crm_status = ?")
        params.append(crm)
    if date_from:
        conditions.append("n.batch_date >= ?")
        params.append(date_from)
    if date_to:
        conditions.append("n.batch_date <= ?")
        params.append(date_to)

    if q:
        fts_rows = db.execute(
            "SELECT rowid FROM news_fts WHERE news_fts MATCH ? ORDER BY rank LIMIT 500",
            (q,)
        ).fetchall()
        ids = [r["rowid"] for r in fts_rows]
        if not ids:
            return jsonify({"total": 0, "page": page, "items": []})
        placeholders = ",".join("?" * len(ids))
        conditions.append(f"n.id IN ({placeholders})")
        params.extend(ids)

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    total = db.execute(
        f"SELECT COUNT(*) FROM news n {where}", params
    ).fetchone()[0]

    offset = (page - 1) * page_size
    rows = db.execute(
        f"""SELECT n.id, n.batch_date, n.category, n.company, n.hq_city,
                   n.summary, n.industry, n.size, n.crm_status, n.round_info, n.url
            FROM news n {where}
            ORDER BY n.batch_date DESC, n.id DESC
            LIMIT ? OFFSET ?""",
        params + [page_size, offset],
    ).fetchall()

    return jsonify({
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [dict(r) for r in rows],
    })


# ---------- API: meta (filter options) ----------

@app.route("/api/meta", methods=["GET"])
def meta():
    db = get_db()
    cats = [r[0] for r in db.execute(
        "SELECT DISTINCT category FROM news ORDER BY category")]
    inds = [r[0] for r in db.execute(
        "SELECT DISTINCT industry FROM news WHERE industry != '' ORDER BY industry")]
    crms = [r[0] for r in db.execute(
        "SELECT DISTINCT crm_status FROM news WHERE crm_status != '' ORDER BY crm_status")]
    return jsonify({"categories": cats, "industries": inds, "crm_statuses": crms})


# ---------- API: trend ----------

@app.route("/api/trend", methods=["GET"])
def trend():
    days = int(request.args.get("days", 30))
    since = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    db = get_db()
    rows = db.execute(
        """SELECT batch_date, category, COUNT(*) as cnt
           FROM news WHERE batch_date >= ?
           GROUP BY batch_date, category
           ORDER BY batch_date""",
        (since,),
    ).fetchall()
    return jsonify([dict(r) for r in rows])


# ---------- Frontend ----------

@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>商机快报 · 数据库</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:"PingFang SC","Microsoft YaHei",Arial,sans-serif;background:#0a0e0a;color:#c2d4c2;min-height:100vh}
header{background:#0c1a0c;border-bottom:1px solid #1a2e1a;padding:18px 32px;display:flex;align-items:center;gap:20px}
header h1{font-size:18px;color:#a8d8a8;letter-spacing:2px;font-weight:700}
header .sub{font-size:12px;color:#3a5a3a}
.main{max-width:1200px;margin:0 auto;padding:24px 24px}

/* filters */
.filters{background:#0f160f;border:1px solid #1a2e1a;border-radius:8px;padding:18px 20px;margin-bottom:20px;display:flex;flex-wrap:wrap;gap:12px;align-items:flex-end}
.filter-group{display:flex;flex-direction:column;gap:5px}
.filter-group label{font-size:11px;color:#3a5a3a;letter-spacing:.8px;text-transform:uppercase}
input[type=text],select{background:#0a0e0a;border:1px solid #1a2e1a;color:#c2d4c2;border-radius:5px;padding:7px 10px;font-size:13px;outline:none;min-width:140px}
input[type=text]:focus,select:focus{border-color:#57ab5a}
input[type=text]#q{min-width:220px}
.btn{background:#57ab5a;color:#0a0e0a;border:none;border-radius:5px;padding:8px 20px;font-size:13px;font-weight:700;cursor:pointer;align-self:flex-end}
.btn:hover{background:#6bc96e}
.btn-reset{background:transparent;color:#3a5a3a;border:1px solid #1a2e1a;margin-left:0}
.btn-reset:hover{color:#c2d4c2;border-color:#3a5a3a}

/* stats bar */
.statsbar{display:flex;gap:20px;margin-bottom:16px;font-size:12px;color:#3a5a3a;align-items:center}
.statsbar b{color:#57ab5a}

/* table */
.table-wrap{overflow-x:auto;border-radius:8px;border:1px solid #1a2e1a}
table{width:100%;border-collapse:collapse;font-size:13px}
th{background:#0c1a0c;color:#3a5a3a;font-weight:600;padding:10px 14px;text-align:left;border-bottom:1px solid #1a2e1a;white-space:nowrap;font-size:11px;letter-spacing:.8px;text-transform:uppercase}
td{padding:12px 14px;border-bottom:1px solid #0f160f;vertical-align:top;line-height:1.6}
tr:last-child td{border-bottom:none}
tr:hover td{background:rgba(87,171,90,.04)}
.badge{display:inline-block;border-radius:3px;padding:2px 8px;font-size:11px;font-weight:600;white-space:nowrap}
.badge-green{background:rgba(87,171,90,.14);color:#57ab5a;border:1px solid rgba(87,171,90,.3)}
.badge-yellow{background:rgba(198,144,38,.11);color:#c69026;border:1px solid rgba(198,144,38,.28)}
.badge-gray{background:rgba(58,90,58,.2);color:#3a5a3a;border:1px solid rgba(58,90,58,.3)}
.badge-blue{background:rgba(68,147,248,.12);color:#4493f8;border:1px solid rgba(68,147,248,.28)}
a.src{color:#4493f8;text-decoration:none;font-size:12px;opacity:.8}
a.src:hover{opacity:1}

/* trend */
.trend-wrap{background:#0f160f;border:1px solid #1a2e1a;border-radius:8px;padding:18px 20px;margin-bottom:20px}
.trend-title{font-size:11px;color:#3a5a3a;letter-spacing:1.5px;text-transform:uppercase;margin-bottom:14px}
#trend-chart{width:100%;height:160px}

/* pagination */
.pagination{display:flex;gap:8px;justify-content:center;margin-top:20px}
.pagination button{background:#0f160f;border:1px solid #1a2e1a;color:#c2d4c2;border-radius:5px;padding:6px 14px;font-size:13px;cursor:pointer}
.pagination button.active{background:#57ab5a;color:#0a0e0a;border-color:#57ab5a;font-weight:700}
.pagination button:disabled{opacity:.3;cursor:default}

.empty{text-align:center;padding:48px;color:#3a5a3a;font-size:14px}
</style>
</head>
<body>
<header>
  <h1>商机快报 · 数据库</h1>
  <span class="sub">行业动态沉淀 / 可搜索 / 可追溯</span>
</header>
<div class="main">

  <!-- Trend chart -->
  <div class="trend-wrap">
    <div class="trend-title">近30天条目趋势</div>
    <canvas id="trend-chart"></canvas>
  </div>

  <!-- Filters -->
  <div class="filters">
    <div class="filter-group">
      <label>关键词</label>
      <input type="text" id="q" placeholder="企业名 / 摘要关键词">
    </div>
    <div class="filter-group">
      <label>新闻类别</label>
      <select id="category"><option value="">全部</option></select>
    </div>
    <div class="filter-group">
      <label>行业</label>
      <select id="industry"><option value="">全部</option></select>
    </div>
    <div class="filter-group">
      <label>CRM状态</label>
      <select id="crm"><option value="">全部</option></select>
    </div>
    <div class="filter-group">
      <label>日期从</label>
      <input type="text" id="date_from" placeholder="2026-08-01" style="min-width:120px">
    </div>
    <div class="filter-group">
      <label>日期至</label>
      <input type="text" id="date_to" placeholder="2026-08-17" style="min-width:120px">
    </div>
    <button class="btn" onclick="doSearch(1)">搜索</button>
    <button class="btn btn-reset" onclick="resetFilters()">重置</button>
  </div>

  <!-- Stats -->
  <div class="statsbar">
    <span>共 <b id="total">—</b> 条</span>
    <span id="page-info"></span>
  </div>

  <!-- Table -->
  <div class="table-wrap">
    <table>
      <thead>
        <tr>
          <th style="width:7%">日期</th>
          <th style="width:7%">类别</th>
          <th style="width:9%">企业</th>
          <th style="width:9%">在华总部</th>
          <th style="width:28%">摘要</th>
          <th style="width:8%">行业</th>
          <th style="width:8%">规模</th>
          <th style="width:9%">CRM</th>
          <th style="width:7%">融资</th>
          <th style="width:8%">原文</th>
        </tr>
      </thead>
      <tbody id="tbody"></tbody>
    </table>
  </div>
  <div class="pagination" id="pagination"></div>
</div>

<script>
// ---- state ----
let currentPage = 1;

// ---- init ----
async function loadMeta() {
  const r = await fetch("/api/meta");
  const d = await r.json();
  const selCat = document.getElementById("category");
  const selInd = document.getElementById("industry");
  const selCrm = document.getElementById("crm");
  d.categories.forEach(c => selCat.innerHTML += `<option>${c}</option>`);
  d.industries.forEach(c => selInd.innerHTML += `<option>${c}</option>`);
  d.crm_statuses.forEach(c => selCrm.innerHTML += `<option>${c}</option>`);
}

async function loadTrend() {
  const r = await fetch("/api/trend?days=30");
  const rows = await r.json();
  if (!rows.length) return;

  // aggregate by date
  const dateSet = [...new Set(rows.map(r => r.batch_date))].sort();
  const catSet  = [...new Set(rows.map(r => r.category))];
  const map = {};
  rows.forEach(r => { map[r.batch_date + r.category] = r.cnt; });

  const canvas = document.getElementById("trend-chart");
  const ctx = canvas.getContext("2d");
  canvas.width  = canvas.offsetWidth;
  canvas.height = 160;
  const W = canvas.width, H = canvas.height;
  const PAD = { top: 10, right: 20, bottom: 30, left: 36 };

  // total per date
  const totals = dateSet.map(d => catSet.reduce((s,c) => s + (map[d+c]||0), 0));
  const maxV   = Math.max(...totals, 1);

  const xStep = (W - PAD.left - PAD.right) / Math.max(dateSet.length - 1, 1);
  const yScale = (H - PAD.top - PAD.bottom) / maxV;

  ctx.clearRect(0, 0, W, H);

  // grid lines
  ctx.strokeStyle = "#1a2e1a";
  ctx.lineWidth = 1;
  [0.25, 0.5, 0.75, 1].forEach(f => {
    const y = H - PAD.bottom - f * (H - PAD.top - PAD.bottom);
    ctx.beginPath(); ctx.moveTo(PAD.left, y); ctx.lineTo(W - PAD.right, y); ctx.stroke();
    ctx.fillStyle = "#3a5a3a"; ctx.font = "10px Arial";
    ctx.fillText(Math.round(f * maxV), 4, y + 4);
  });

  // line
  ctx.strokeStyle = "#57ab5a";
  ctx.lineWidth = 2;
  ctx.beginPath();
  totals.forEach((v, i) => {
    const x = PAD.left + i * xStep;
    const y = H - PAD.bottom - v * yScale;
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  ctx.stroke();

  // dots + labels
  totals.forEach((v, i) => {
    const x = PAD.left + i * xStep;
    const y = H - PAD.bottom - v * yScale;
    ctx.fillStyle = "#57ab5a";
    ctx.beginPath(); ctx.arc(x, y, 3, 0, Math.PI*2); ctx.fill();
  });

  // x-axis labels (show every 3rd)
  ctx.fillStyle = "#3a5a3a"; ctx.font = "10px Arial"; ctx.textAlign = "center";
  dateSet.forEach((d, i) => {
    if (i % 3 !== 0 && i !== dateSet.length - 1) return;
    const x = PAD.left + i * xStep;
    ctx.fillText(d.slice(5), x, H - 6);
  });
}

// ---- search ----
function getParams(page) {
  const p = new URLSearchParams();
  const q = document.getElementById("q").value.trim();
  if (q) p.set("q", q);
  ["category","industry","crm","date_from","date_to"].forEach(id => {
    const v = document.getElementById(id).value.trim();
    if (v) p.set(id, v);
  });
  p.set("page", page);
  return p;
}

const CRM_BADGE = {
  "合作中":   "badge-green",
  "合作中断": "badge-yellow",
  "无合作":   "badge-gray",
};
const CAT_BADGE = {
  "融资":"badge-blue","上市":"badge-blue",
  "出海":"badge-green","战略合作":"badge-green",
  "成立":"badge-gray",
};

async function doSearch(page) {
  currentPage = page;
  const params = getParams(page);
  const r = await fetch("/api/search?" + params.toString());
  const d = await r.json();

  document.getElementById("total").textContent = d.total;
  const totalPages = Math.ceil(d.total / d.page_size);
  document.getElementById("page-info").textContent =
    d.total > 0 ? `第 ${page} / ${totalPages} 页` : "";

  const tbody = document.getElementById("tbody");
  if (!d.items.length) {
    tbody.innerHTML = `<tr><td colspan="10" class="empty">未找到符合条件的记录</td></tr>`;
    document.getElementById("pagination").innerHTML = "";
    return;
  }

  tbody.innerHTML = d.items.map(item => `
    <tr>
      <td style="white-space:nowrap;color:#3a5a3a">${item.batch_date}</td>
      <td><span class="badge ${CAT_BADGE[item.category]||'badge-gray'}">${item.category}</span></td>
      <td style="font-weight:600">${item.company}</td>
      <td style="color:#3a5a3a;font-size:12px">${item.hq_city||""}</td>
      <td style="font-size:12px">${item.summary||""}</td>
      <td style="font-size:12px">${item.industry||""}</td>
      <td style="font-size:12px;color:#3a5a3a">${item.size||""}</td>
      <td><span class="badge ${CRM_BADGE[item.crm_status]||'badge-gray'}">${item.crm_status||""}</span></td>
      <td style="font-size:12px;color:#3a5a3a">${item.round_info||""}</td>
      <td>${item.url ? `<a class="src" href="${item.url}" target="_blank">查看</a>` : ""}</td>
    </tr>`).join("");

  // pagination
  const pg = document.getElementById("pagination");
  pg.innerHTML = "";
  const mkBtn = (label, p, disabled, active) => {
    const b = document.createElement("button");
    b.textContent = label;
    if (disabled) b.disabled = true;
    if (active) b.classList.add("active");
    if (!disabled) b.onclick = () => doSearch(p);
    return b;
  };
  pg.appendChild(mkBtn("上一页", page-1, page<=1, false));
  const start = Math.max(1, page-2), end = Math.min(totalPages, page+2);
  for (let i=start; i<=end; i++) pg.appendChild(mkBtn(i, i, false, i===page));
  pg.appendChild(mkBtn("下一页", page+1, page>=totalPages, false));
}

function resetFilters() {
  ["q","date_from","date_to"].forEach(id => document.getElementById(id).value="");
  ["category","industry","crm"].forEach(id => document.getElementById(id).value="");
  doSearch(1);
}

// enter key in search box
document.addEventListener("DOMContentLoaded", () => {
  loadMeta();
  loadTrend();
  doSearch(1);
  document.getElementById("q").addEventListener("keydown", e => {
    if (e.key === "Enter") doSearch(1);
  });
});
</script>
</body>
</html>
"""


if __name__ == "__main__":
    init_db()
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
