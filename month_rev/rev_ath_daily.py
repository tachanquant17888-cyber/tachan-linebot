"""
月營收連續 2 個月創歷史新高 + 兩月營收 > 1 億 + 股價站上半年線（120 日均線）

每天跑一次，當天名單存成 month_rev/picks/YYYYMMDD.csv，並跟同一期營收之前幾天的名單比對，
只把「新出現」的股票詳細列出，已推過的只列代號。

兩種用法：
  GitHub Actions（07:00）：python month_rev/rev_ath_daily.py --store
      比對紀錄存 Upstash Redis，訊息存 rev_ath:daily:YYYYMMDD，Render 08:00 讀出推播到 Discord
  本機手動：uv run --python 3.12 --with finlab --with python-dotenv --with upstash-redis python month_rev/rev_ath_daily.py [--push]
      沒有 Redis 設定時用 picks/*.csv 比對；--push 直接推播到 DISCORD_WEBHOOK_URL_REV
"""
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parent
PICKS_DIR = BASE / "picks"
TZ = ZoneInfo("Asia/Taipei")
load_dotenv(BASE.parent / ".env")

DAILY_KEY_PREFIX = "rev_ath:daily:"     # 當日訊息 + CSV（Render 08:00 讀取推播）
SEEN_KEY_PREFIX = "rev_ath:seen:"       # 同一期營收已出現過的股票 {代號: {"name", "first"}}
PUSHED_KEY_PREFIX = "rev_ath:pushed:"   # Render 推播成功後寫入（main.py）
DAILY_TTL = 14 * 24 * 60 * 60
SEEN_TTL = 70 * 24 * 60 * 60


def get_redis():
    if not (os.getenv("UPSTASH_REDIS_REST_URL") and os.getenv("UPSTASH_REDIS_REST_TOKEN")):
        return None
    from upstash_redis import Redis
    return Redis.from_env()


def screen() -> tuple[pd.DataFrame, dict]:
    import finlab
    from finlab import data

    token = os.getenv("FINLAB_API_TOKEN")
    finlab.login(token) if token else finlab.login()

    rev = data.get("monthly_revenue:當月營收")          # 含尚未到截止日、部分公司已公布的最新一期
    yoy = data.get("monthly_revenue:去年同月增減(%)")
    info = data.get("company_basic_info").set_index("stock_id")
    close = data.get("price:收盤價")

    prev_high = rev.shift(1).cummax()
    ath = (rev > prev_high) & (rev.notna().cumsum() >= 24)
    ath2 = ath.astype(int).rolling(2, min_periods=2).sum() == 2
    big = (rev > 1e5) & (rev.shift(1) > 1e5)          # 單位千元：1 億 = 100,000 千元

    period = rev.index[-1]
    cand = (ath2 & big).iloc[-1]
    cand = list(cand[cand].index)

    ma120 = close.rolling(120, min_periods=120).mean().iloc[-1]
    last_close = close.iloc[-1]
    rows = []
    for s in cand:
        c, m = last_close.get(s), ma120.get(s)
        if pd.isna(c) or pd.isna(m) or c <= m:
            continue
        r_now, r_prev = rev[s].iloc[-1], rev[s].iloc[-2]
        rows.append({
            "期別": period.strftime("%Y-%m-%d"),
            "代號": s,
            "名稱": info["公司簡稱"].get(s, ""),
            "產業": info["產業類別"].get(s, ""),
            "當月營收億": round(r_now / 1e5, 2),
            "上月營收億": round(r_prev / 1e5, 2),
            "MoM%": round((r_now / r_prev - 1) * 100, 1),
            "YoY%": round(yoy[s].iloc[-1], 1) if pd.notna(yoy[s].iloc[-1]) else None,
            "收盤": float(c),
            "半年線": round(float(m), 2),
            "距半年線%": round((c / m - 1) * 100, 1),
        })
    df = pd.DataFrame(rows, columns=["期別", "代號", "名稱", "產業", "當月營收億", "上月營收億",
                                     "MoM%", "YoY%", "收盤", "半年線", "距半年線%"])
    meta = {
        "period": period,
        "published": int(rev.iloc[-1].notna().sum()),
        "price_date": close.index[-1],
        "cand_rev": len(cand),
    }
    return df.sort_values("距半年線%", ascending=False), meta


# ── 比對紀錄：之前幾天出現過的股票 {代號: 名稱} ──
def previous_from_csv(period: str, today: str) -> dict[str, str]:
    codes = {}
    for f in sorted(PICKS_DIR.glob("*.csv")):
        if f.stem >= today:
            continue
        old = pd.read_csv(f, dtype={"代號": str})
        old = old[old["期別"] == period]
        codes.update(zip(old["代號"], old["名稱"]))
    return codes


def previous_from_redis(redis, period: str, today: str) -> dict[str, str]:
    seen = redis.hgetall(SEEN_KEY_PREFIX + period) or {}
    out = {}
    for code, v in seen.items():
        v = json.loads(v)
        if v["first"] < today:                         # 同一天重跑不算「之前出現過」
            out[code] = v["name"]
    return out


def update_seen_redis(redis, period: str, today: str, df: pd.DataFrame):
    key = SEEN_KEY_PREFIX + period
    seen = redis.hgetall(key) or {}
    for code, name in zip(df["代號"], df["名稱"]):
        if code not in seen:
            redis.hset(key, code, json.dumps({"name": name, "first": today}, ensure_ascii=False))
    redis.expire(key, SEEN_TTL)


def build_message(df: pd.DataFrame, meta: dict, prev: dict[str, str]) -> str:
    period = meta["period"]
    rev_month = (period - pd.DateOffset(months=1)).month
    new = df[~df["代號"].isin(prev)]
    kept = df[df["代號"].isin(prev)]
    dropped = sorted(set(prev) - set(df["代號"]))

    lines = [
        "📈 **月營收連續2月創新高 + 站上半年線**",
        f"{rev_month}月營收（截止 {period:%m/%d}）｜上市櫃已公布 {meta['published']} 家｜股價 {meta['price_date']:%m/%d} 收盤",
        "",
    ]
    if new.empty:
        lines.append("🆕 今日無新增")
    else:
        lines.append(f"🆕 **今日新增 {len(new)} 檔**")
        for _, r in new.iterrows():
            yoy = f"{r['YoY%']:+.1f}%" if pd.notna(r["YoY%"]) else "—"
            lines += [
                f"**{r['代號']} {r['名稱']}**｜{r['產業']}",
                f"　營收 {r['當月營收億']:.2f}億（上月 {r['上月營收億']:.2f}億）MoM {r['MoM%']:+.1f}%｜YoY {yoy}",
                f"　收盤 {r['收盤']:g}｜半年線 {r['半年線']:g}（{r['距半年線%']:+.1f}%）",
            ]
    if not kept.empty:
        lines += ["", f"📋 先前已推播、仍符合（{len(kept)}）",
                  "　" + "、".join(f"{c} {n}" for c, n in zip(kept["代號"], kept["名稱"]))]
    if dropped:
        lines += ["", f"⚠️ 先前推播、今日已不符合（{len(dropped)}）：" + "、".join(f"{c} {prev[c]}" for c in dropped)]
    lines += ["", f"目前共 {len(df)} 檔符合（營收條件 {meta['cand_rev']} 檔，站上半年線 {len(df)} 檔）"]
    return "\n".join(lines)


def push(text: str):
    url = os.getenv("DISCORD_WEBHOOK_URL_REV")
    if not url:
        raise SystemExit("⚠️ 未設定 DISCORD_WEBHOOK_URL_REV")
    chunks, buf = [], ""
    for line in text.splitlines(keepends=True):      # Discord 單則上限 2000 字
        if len(buf) + len(line) > 1900:
            chunks.append(buf)
            buf = ""
        buf += line
    if buf:
        chunks.append(buf)
    for c in chunks:
        requests.post(url, json={"content": c}, timeout=15).raise_for_status()


def main():
    store = "--store" in sys.argv
    redis = get_redis()
    if store and redis is None:
        raise SystemExit("⚠️ --store 需要 UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN")
    PICKS_DIR.mkdir(exist_ok=True)
    today = datetime.now(TZ).strftime("%Y%m%d")

    df, meta = screen()
    period = meta["period"].strftime("%Y-%m-%d")
    prev = previous_from_redis(redis, period, today) if redis else previous_from_csv(period, today)
    msg = build_message(df, meta, prev)

    csv_path = PICKS_DIR / f"{today}.csv"
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    print(msg)
    print(f"\n已存 {csv_path}")

    if store and redis.get(PUSHED_KEY_PREFIX + today):
        # 今天 Render 已推播過：不再覆寫訊息/比對紀錄，避免把沒推出去的新股票記成「已推播」
        print(f"今日已推播（{PUSHED_KEY_PREFIX}{today}），不更新 Redis")
        store = False
    if store:
        redis.set(DAILY_KEY_PREFIX + today,
                  json.dumps({"message": msg, "csv": df.to_csv(index=False), "period": period}, ensure_ascii=False),
                  ex=DAILY_TTL)
        update_seen_redis(redis, period, today, df)
        print(f"已存 Redis {DAILY_KEY_PREFIX}{today}")
    if "--push" in sys.argv:
        push(msg)
        print("已推播 Discord")


if __name__ == "__main__":
    main()
