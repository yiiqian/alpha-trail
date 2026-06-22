# -*- coding: utf-8 -*-
"""
季度持仓追踪脚本 (基于 Tushare 十大流通股东数据反向扫描)
===========================================================

追踪对象 (可在下方 TARGETS 修改):
  - 高毅晓峰2号致信基金   (私募产品)
  - 郑文宝               (个人/牛散)
  - 伍文彬               (个人/牛散)

原理:
  私募和个人没有强制持仓披露义务,唯一的公开痕迹是 *上市公司* 每季度披露的
  "十大流通股东" 名单。本脚本逐只股票调用 Tushare 的 top10_floatholders 接口,
  反向找出目标股东出现在哪些股票里,并对比上一季度,标记 新进/加仓/减仓/退出。

局限 (务必知悉):
  1. 只能看到 "够大" 的持仓——没进某只票前十大流通股东就看不到。
  2. 季度频率 + 披露时滞 (半个月到三个月)。
  3. 同名风险——个人名字可能重名,需结合持股特征人工核对。
  4. 全市场约 5000+ 只票,每季扫描需数千次 API 调用,脚本已内置缓存/限速/断点续跑。

使用方法:见同目录 README.md
"""

import os
import sys
import time
import json
import argparse
from datetime import datetime

try:
    import pandas as pd
except ImportError:
    sys.exit("缺少依赖 pandas,请先运行: pip install pandas")

try:
    import tushare as ts
except ImportError:
    sys.exit("缺少依赖 tushare,请先运行: pip install tushare")


# ============================================================
# ====================  配置区 (按需修改)  ====================
# ============================================================

# 你的 Tushare token,从环境变量 TUSHARE_TOKEN 读取(不要硬编码进代码,以免泄露)。
#   运行前设置一次即可:
#     macOS/Linux:  export TUSHARE_TOKEN=你的token
#     Windows(PowerShell):  $env:TUSHARE_TOKEN="你的token"
TUSHARE_TOKEN = os.environ.get("TUSHARE_TOKEN", "")
if not TUSHARE_TOKEN:
    sys.exit("未检测到 Tushare token。请先设置环境变量 TUSHARE_TOKEN 后再运行,"
             "例如: export TUSHARE_TOKEN=你的token")

# 追踪的股东名 (支持模糊匹配:股东名里 *包含* 该字符串即命中)
#
# 命中策略:关键词越短越唯一,命中率越高,但别短到误伤他人。
#   - 私募产品在十大流通股东里的登记名常带通道/全称后缀,例如
#     "高毅晓峰2号致信基金" / "高毅晓峰2号致信证券投资基金"。
#     用 "高毅晓峰2号致信" 这个片段最稳:足够独特、又能兼容后缀差异。
#   - 个人股东用本名三个字即可,但注意 *重名风险*:报告里会列出持股数、
#     占流通股比例和所属股票,拿到后结合该牛散的风格人工核一眼排除同名。
TARGETS = [
    "高毅晓峰2号致信",   # 高毅晓峰2号致信基金 (邓晓峰私募)
    "郑文宝",
    "伍文彬",
]

# 可选:想抓邓晓峰旗下 *整个* 高毅晓峰系列(1号/2号/精选等),
# 把 "高毅晓峰" 加进上面的 TARGETS 即可(口径更宽,会命中更多产品)。
# 注意它会同时命中 "高毅晓峰2号致信",报告里按产品全名区分,不影响使用。

# 每分钟最大 API 调用次数 (Tushare 按积分限频;保守取值避免撞限)。
# 2000~5000 积分通常 ~200次/分钟;不确定就保守填 120。
MAX_CALLS_PER_MIN = 120

# 缓存目录 (扫过的季度数据存这里,断点续跑/避免重复扫描)
CACHE_DIR = "tushare_cache"

# 输出目录
OUTPUT_DIR = "reports"


# ============================================================
# ========================  工具函数  ========================
# ============================================================

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def quarter_to_period(q):
    """'2024Q1' -> '20240331' (季报 end_date)"""
    year = q[:4]
    qn = q[-1]
    return {"1": year + "0331", "2": year + "0630",
            "3": year + "0930", "4": year + "1231"}[qn]


def prev_quarter(q):
    """'2024Q1' -> '2023Q4'"""
    year = int(q[:4])
    qn = int(q[-1])
    if qn == 1:
        return f"{year-1}Q4"
    return f"{year}Q{qn-1}"


def period_label(period):
    """'20240331' -> '2024Q1'"""
    y, md = period[:4], period[4:]
    return f"{y}Q{ {'0331':1,'0630':2,'0930':3,'1231':4}[md] }"


class RateLimiter:
    """简单的每分钟限频器"""
    def __init__(self, max_per_min):
        self.interval = 60.0 / max(1, max_per_min)
        self.last = 0.0

    def wait(self):
        now = time.time()
        delta = now - self.last
        if delta < self.interval:
            time.sleep(self.interval - delta)
        self.last = time.time()


def safe_call(func, limiter, *args, retries=5, **kwargs):
    """带限速 + 指数退避重试的 API 调用"""
    for attempt in range(retries):
        limiter.wait()
        try:
            return func(*args, **kwargs)
        except Exception as e:
            msg = str(e)
            # 触发限频 -> 等待更久
            wait = min(60, 5 * (2 ** attempt))
            if "每分钟" in msg or "频率" in msg or "limit" in msg.lower():
                log(f"  触发限频,等待 {wait}s 后重试 ({attempt+1}/{retries})...")
            else:
                log(f"  调用异常: {msg[:80]} — 等待 {wait}s 重试 ({attempt+1}/{retries})")
            time.sleep(wait)
    log("  ⚠ 多次重试仍失败,跳过此次调用。")
    return None


# ============================================================
# =====================  核心:扫描一季度  =====================
# ============================================================

def scan_quarter(pro, limiter, period, stock_list):
    """
    扫描指定季度全市场,返回命中目标股东的持仓 DataFrame。
    带缓存:已扫描的 period 直接读缓存,避免重复消耗 API。
    """
    os.makedirs(CACHE_DIR, exist_ok=True)
    cache_file = os.path.join(CACHE_DIR, f"hits_{period}.csv")
    progress_file = os.path.join(CACHE_DIR, f"progress_{period}.json")

    if os.path.exists(cache_file) and not os.path.exists(progress_file):
        log(f"[{period}] 命中完整缓存,直接读取。")
        return pd.read_csv(cache_file, dtype={"ts_code": str})

    # 断点续跑:读取已处理到哪只股票
    done = set()
    hits = []
    if os.path.exists(progress_file):
        with open(progress_file, "r", encoding="utf-8") as f:
            done = set(json.load(f).get("done", []))
        if os.path.exists(cache_file):
            prev = pd.read_csv(cache_file, dtype={"ts_code": str})
            hits = prev.to_dict("records")
        log(f"[{period}] 断点续跑,已完成 {len(done)} 只,命中 {len(hits)} 条。")

    total = len(stock_list)
    for i, ts_code in enumerate(stock_list, 1):
        if ts_code in done:
            continue
        df = safe_call(pro.top10_floatholders, limiter,
                       ts_code=ts_code, period=period)
        if df is not None and not df.empty:
            for _, row in df.iterrows():
                name = str(row.get("holder_name", ""))
                for t in TARGETS:
                    if t in name:
                        hits.append({
                            "target": t,
                            "ts_code": ts_code,
                            "holder_name": name,
                            "hold_amount": row.get("hold_amount"),      # 持股数量(股)
                            "hold_ratio": row.get("hold_ratio"),        # 占流通股比例(%)
                            "hold_float_ratio": row.get("hold_float_ratio"),
                            "hold_change": row.get("hold_change"),      # 较上期变动(股)
                            "ann_date": row.get("ann_date"),
                            "period": period,
                        })
        done.add(ts_code)

        # 每 200 只存一次进度 (断点续跑保险)
        if i % 200 == 0 or i == total:
            pd.DataFrame(hits).to_csv(cache_file, index=False)
            with open(progress_file, "w", encoding="utf-8") as f:
                json.dump({"done": list(done)}, f)
            log(f"[{period}] 进度 {i}/{total} ({i*100//total}%),命中 {len(hits)} 条。")

    # 扫描完成,删除进度文件 (标记缓存为完整)
    pd.DataFrame(hits).to_csv(cache_file, index=False)
    if os.path.exists(progress_file):
        os.remove(progress_file)
    log(f"[{period}] 扫描完成,共命中 {len(hits)} 条持仓记录。")
    return pd.DataFrame(hits)


def enrich_names(pro, limiter, df):
    """给 ts_code 补上股票名称和所属行业"""
    if df.empty:
        return df
    basic = safe_call(pro.stock_basic, limiter,
                      exchange="", list_status="L",
                      fields="ts_code,name,industry")
    if basic is not None:
        df = df.merge(basic, on="ts_code", how="left")
    else:
        df["name"] = ""
        df["industry"] = ""
    return df


# ============================================================
# ===================  对比两季度 -> 调仓  ===================
# ============================================================

def build_comparison(cur, prev, target):
    """
    对比某个 target 在本季 vs 上季的持仓,标记状态。
    返回 list[dict]。
    """
    cur_t = cur[cur["target"] == target].set_index("ts_code") if not cur.empty else pd.DataFrame()
    prev_t = prev[prev["target"] == target].set_index("ts_code") if not prev.empty else pd.DataFrame()

    cur_codes = set(cur_t.index) if len(cur_t) else set()
    prev_codes = set(prev_t.index) if len(prev_t) else set()
    all_codes = cur_codes | prev_codes

    rows = []
    for code in sorted(all_codes):
        in_cur = code in cur_codes
        in_prev = code in prev_codes
        cur_amt = float(cur_t.loc[code, "hold_amount"]) if in_cur and pd.notna(cur_t.loc[code, "hold_amount"]) else 0.0
        prev_amt = float(prev_t.loc[code, "hold_amount"]) if in_prev and pd.notna(prev_t.loc[code, "hold_amount"]) else 0.0
        name = (cur_t.loc[code, "name"] if in_cur else prev_t.loc[code, "name"]) if "name" in (cur_t.columns if in_cur else prev_t.columns) else ""
        industry = (cur_t.loc[code, "industry"] if in_cur else prev_t.loc[code, "industry"]) if "industry" in (cur_t.columns if in_cur else prev_t.columns) else ""

        if in_cur and not in_prev:
            status = "新进"
        elif in_prev and not in_cur:
            status = "退出"
        elif cur_amt > prev_amt:
            status = "加仓"
        elif cur_amt < prev_amt:
            status = "减仓"
        else:
            status = "不变"

        rows.append({
            "股票代码": code,
            "股票名称": name if isinstance(name, str) else "",
            "行业": industry if isinstance(industry, str) else "",
            "状态": status,
            "本季持股(万股)": round(cur_amt / 1e4, 2) if cur_amt else 0,
            "上季持股(万股)": round(prev_amt / 1e4, 2) if prev_amt else 0,
            "变动(万股)": round((cur_amt - prev_amt) / 1e4, 2),
            "占流通股%": round(float(cur_t.loc[code, "hold_ratio"]), 2) if in_cur and pd.notna(cur_t.loc[code, "hold_ratio"]) else None,
        })
    return rows


# ============================================================
# ========================  HTML 报告  ========================
# ============================================================

def render_report(cur_q, prev_q, comparisons, out_path):
    """生成可视化 HTML 报告 (自包含,内联 CSS,可双击在浏览器打开)"""
    STATUS_COLOR = {
        "新进": "#1a7f37", "加仓": "#2da44e", "减仓": "#d1242f",
        "退出": "#82071e", "不变": "#57606a",
    }

    def status_badge(s):
        c = STATUS_COLOR.get(s, "#57606a")
        return f'<span style="background:{c};color:#fff;padding:2px 8px;border-radius:10px;font-size:12px;white-space:nowrap">{s}</span>'

    sections = []
    for target, rows in comparisons.items():
        if not rows:
            body = '<p class="empty">本季与上季均未在任何股票的十大流通股东中发现该股东。</p>'
        else:
            # 统计
            cnt = {}
            for r in rows:
                cnt[r["状态"]] = cnt.get(r["状态"], 0) + 1
            summary = " ".join(f'{status_badge(k)}&nbsp;{v}' for k, v in cnt.items())

            trs = []
            # 排序:新进/加仓在前,退出/减仓其次,不变最后
            order = {"新进": 0, "加仓": 1, "减仓": 2, "退出": 3, "不变": 4}
            for r in sorted(rows, key=lambda x: (order.get(x["状态"], 9), -abs(x["变动(万股)"]))):
                chg = r["变动(万股)"]
                chg_color = "#2da44e" if chg > 0 else ("#d1242f" if chg < 0 else "#57606a")
                chg_str = f'+{chg:,.2f}' if chg > 0 else f'{chg:,.2f}'
                trs.append(f"""
                <tr>
                  <td class="mono">{r['股票代码']}</td>
                  <td><b>{r['股票名称']}</b></td>
                  <td class="muted">{r['行业'] or '—'}</td>
                  <td>{status_badge(r['状态'])}</td>
                  <td class="num">{r['本季持股(万股)']:,.2f}</td>
                  <td class="num">{r['上季持股(万股)']:,.2f}</td>
                  <td class="num" style="color:{chg_color};font-weight:600">{chg_str}</td>
                  <td class="num">{r['占流通股%'] if r['占流通股%'] is not None else '—'}</td>
                </tr>""")
            body = f"""
            <div class="summary">{summary}</div>
            <table>
              <thead><tr>
                <th>代码</th><th>名称</th><th>行业</th><th>状态</th>
                <th class="num">本季持股<br><span class="unit">万股</span></th>
                <th class="num">上季持股<br><span class="unit">万股</span></th>
                <th class="num">变动<br><span class="unit">万股</span></th>
                <th class="num">占流通股<br><span class="unit">%</span></th>
              </tr></thead>
              <tbody>{''.join(trs)}</tbody>
            </table>"""
        sections.append(f'<section><h2>{target}</h2>{body}</section>')

    html = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>季度持仓追踪报告 {cur_q}</title>
<style>
  :root {{ color-scheme: light }}
  * {{ box-sizing: border-box }}
  body {{ font-family: -apple-system, "PingFang SC", "Microsoft YaHei", sans-serif;
         background:#f6f8fa; color:#1f2328; margin:0; padding:32px; line-height:1.5 }}
  .wrap {{ max-width: 1040px; margin: 0 auto }}
  header {{ margin-bottom: 28px }}
  h1 {{ font-size: 24px; margin: 0 0 6px }}
  .sub {{ color:#57606a; font-size: 14px }}
  section {{ background:#fff; border:1px solid #d0d7de; border-radius:12px;
            padding: 20px 24px; margin-bottom: 20px }}
  h2 {{ font-size: 18px; margin: 0 0 14px; padding-bottom:10px; border-bottom:1px solid #eaeef2 }}
  .summary {{ margin-bottom: 14px; font-size: 13px; color:#57606a }}
  table {{ width:100%; border-collapse: collapse; font-size: 13px }}
  th, td {{ padding: 8px 10px; text-align: left; border-bottom: 1px solid #eaeef2 }}
  th {{ color:#57606a; font-weight: 600; font-size: 12px; vertical-align: bottom }}
  .num {{ text-align: right; font-variant-numeric: tabular-nums }}
  .mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color:#57606a }}
  .muted {{ color:#57606a }}
  .unit {{ font-weight: 400; color:#8c959f; font-size: 11px }}
  .empty {{ color:#8c959f; font-style: italic; padding: 12px 0 }}
  tbody tr:hover {{ background:#f6f8fa }}
  footer {{ color:#8c959f; font-size:12px; margin-top:24px; line-height:1.8 }}
</style></head>
<body><div class="wrap">
<header>
  <h1>季度持仓追踪报告</h1>
  <div class="sub">本季 <b>{cur_q}</b> &nbsp;vs&nbsp; 上季 <b>{prev_q}</b> &nbsp;·&nbsp; 生成于 {datetime.now().strftime('%Y-%m-%d %H:%M')}</div>
</header>
{''.join(sections)}
<footer>
  数据来源:Tushare 十大流通股东 (top10_floatholders)。<br>
  ⚠ 局限:仅能看到进入个股前十大流通股东的持仓(露出水面的部分,非完整持仓);季报披露存在时滞;个人股东存在重名风险,请结合持股特征人工核对。<br>
  持股数量来自交易所定期报告,"变动"为本季 vs 上季持股数量之差。
</footer>
</div></body></html>"""

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(html)
    return out_path


# ============================================================
# ===========================  主流程  ===========================
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="季度持仓追踪 (Tushare 十大流通股东反向扫描)")
    parser.add_argument("--quarter", required=True,
                        help="本季,如 2024Q1 / 2024Q2 / 2024Q3 / 2024Q4")
    parser.add_argument("--prev", default=None,
                        help="上季 (默认自动取上一季度)")
    args = parser.parse_args()

    cur_q = args.quarter.upper()
    prev_q = (args.prev or prev_quarter(cur_q)).upper()
    cur_period = quarter_to_period(cur_q)
    prev_period = quarter_to_period(prev_q)

    log(f"追踪对象: {', '.join(TARGETS)}")
    log(f"本季 {cur_q} ({cur_period})  vs  上季 {prev_q} ({prev_period})")

    ts.set_token(TUSHARE_TOKEN)
    pro = ts.pro_api()
    limiter = RateLimiter(MAX_CALLS_PER_MIN)

    # 1) 取全市场股票列表
    log("获取全市场股票列表...")
    basic = safe_call(pro.stock_basic, limiter,
                      exchange="", list_status="L", fields="ts_code,name,industry")
    if basic is None or basic.empty:
        sys.exit("无法获取股票列表,请检查 token / 网络 / 积分权限。")
    stock_list = basic["ts_code"].tolist()
    log(f"共 {len(stock_list)} 只上市股票待扫描。")
    log("提示:首次扫描需较长时间(数千次API调用),已开启缓存与断点续跑,中断后重跑会接着上次进度。")

    # 2) 扫描两个季度
    cur_hits = scan_quarter(pro, limiter, cur_period, stock_list)
    prev_hits = scan_quarter(pro, limiter, prev_period, stock_list)

    # 3) 补名称/行业
    cur_hits = enrich_names(pro, limiter, cur_hits)
    prev_hits = enrich_names(pro, limiter, prev_hits)

    # 4) 逐 target 对比
    comparisons = {}
    for t in TARGETS:
        comparisons[t] = build_comparison(cur_hits, prev_hits, t)

    # 5) 输出 HTML + CSV
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    html_path = os.path.join(OUTPUT_DIR, f"持仓追踪_{cur_q}.html")
    render_report(cur_q, prev_q, comparisons, html_path)

    # CSV 数据底稿
    all_rows = []
    for t, rows in comparisons.items():
        for r in rows:
            r2 = {"股东": t, **r}
            all_rows.append(r2)
    if all_rows:
        csv_path = os.path.join(OUTPUT_DIR, f"持仓追踪_{cur_q}.csv")
        pd.DataFrame(all_rows).to_csv(csv_path, index=False, encoding="utf-8-sig")
        log(f"CSV 底稿已保存: {csv_path}")

    log(f"✅ 完成!报告: {html_path}")
    log("   双击该 HTML 文件即可在浏览器查看。")


if __name__ == "__main__":
    main()
