import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import httpx
from curl_cffi import requests as curl_requests
from loguru import logger

PAGE_URL = "https://defillama.com/stablecoins"
BARK_URL = "https://api.day.app/JiQxztpaqb8aNNYQDShQFe"
DEFAULT_THRESHOLD = 285_000_000_000
CHECK_INTERVAL = 60
ALERT_TIMES = 5
ALERT_GAP_SECONDS = 2
WATCH_SYMBOLS = ("USDT", "USDC")
CHANGE_1D_MIN = 0.1
CHANGE_REPORT_INTERVAL = 24 * 60 * 60
STATE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stablecoin_mcap_alert_state.json")
CHANGE_STATE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stablecoin_supply_change_state.json")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml",
}

NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
    re.S,
)

if __name__ == "__main__":
    if len(sys.argv) == 1 or sys.argv[1] == "run" or "once" not in sys.argv[1:]:
        logger.add(
            "log{}.log".format(os.path.basename(os.path.abspath(__file__))),
            rotation="1 MB",
            retention="3 days",
            level="INFO",
        )

logger.info(
    f"start with file {os.path.basename(os.path.abspath(__file__))} pid {os.getpid()}@ filetime {datetime.fromtimestamp(os.path.getctime(os.path.abspath(__file__))).strftime('%Y-%m-%d, %H:%M:%S')}"
)


def format_billions(value: float) -> str:
    return f"{value / 1_000_000_000:.3f}b"


def format_pct(value: float) -> str:
    return f"{value:+.2f}%"


def format_threshold(value: float) -> str:
    text = f"{value / 1_000_000_000:.3f}".rstrip("0").rstrip(".")
    return f"{text}b"


def parse_threshold(text: str) -> float:
    raw = text.strip().lower().replace(",", "").replace("_", "")
    billions = raw.endswith("b")
    if billions:
        raw = raw[:-1]
    value = float(raw)
    if billions or abs(value) < 10_000:
        value *= 1_000_000_000
    return value


def parse_args(argv: list[str]) -> tuple[float, bool]:
    once = False
    threshold_text = None
    for arg in argv[1:]:
        if arg in ("run", "once"):
            once = once or arg == "once"
            continue
        if threshold_text is not None:
            raise SystemExit("用法: python stablecoin_mcap_monitor.py [run|once] [阈值]，例如 285 或 285b")
        threshold_text = arg
    if threshold_text is None:
        return DEFAULT_THRESHOLD, once
    try:
        threshold = parse_threshold(threshold_text)
    except ValueError:
        raise SystemExit(f"无法解析阈值: {threshold_text}，示例: 285 或 285b")
    if threshold <= 0:
        raise SystemExit("阈值必须大于 0")
    return threshold, once


def fetch_page(session: curl_requests.Session) -> tuple[dict, dict[str, float]]:
    response = session.get(PAGE_URL, headers=HEADERS, timeout=40)
    if response.status_code != 200:
        raise RuntimeError(f"页面状态 {response.status_code}")
    match = NEXT_DATA_RE.search(response.text)
    if not match:
        raise RuntimeError("页面没有 __NEXT_DATA__，读不到 Total Stablecoins Market Cap")
    page = json.loads(match.group(1))
    page_props = page["props"]["pageProps"]
    summary = page_props["defaultChartData"]["summary"]
    summary["totalMcapCurrent"] = float(summary["totalMcapCurrent"])
    changes: dict[str, float] = {}
    for asset in page_props["filteredPeggedAssets"]:
        symbol = asset.get("symbol")
        if symbol in WATCH_SYMBOLS and asset.get("change_1d") is not None:
            changes[symbol] = float(asset["change_1d"])
    missing = [symbol for symbol in WATCH_SYMBOLS if symbol not in changes]
    if missing:
        raise RuntimeError(f"页面没有这些币的 1d Change: {', '.join(missing)}")
    return summary, changes


def already_alerted(threshold: float) -> bool:
    if not os.path.exists(STATE_PATH):
        return False
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            state = json.load(f)
        if not state.get("alerted"):
            return False
        saved = state.get("threshold")
        if saved is None:
            return True
        return abs(float(saved) - threshold) < 1
    except Exception as e:
        logger.warning(f"读取告警状态失败，继续监控: {e}")
        return False


def mark_alerted(summary: dict, threshold: float) -> None:
    payload = {
        "alerted": True,
        "threshold": threshold,
        "totalMcapCurrent": summary["totalMcapCurrent"],
        "dataTimestamp": summary.get("dataTimestamp"),
        "alertedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)


def send_bark_burst(client: httpx.Client, summary: dict, threshold: float) -> bool:
    mcap = summary["totalMcapCurrent"]
    as_of = ""
    ts = summary.get("dataTimestamp")
    if ts:
        as_of = datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")
    line = format_threshold(threshold)
    title = f"稳定币总市值到达 {line}"
    body = f"Total Stablecoins Market Cap {format_billions(mcap)}"
    if as_of:
        body += f"（页面 as of {as_of}）"
    body += f"，告警线 {line}"
    ok = 0
    for i in range(1, ALERT_TIMES + 1):
        try:
            response = client.post(
                BARK_URL,
                json={"title": title, "body": f"{body} [{i}/{ALERT_TIMES}]", "sound": "update"},
                headers={"Content-Type": "application/json; charset=utf-8"},
            )
            data = response.json() if response.content else {}
            if response.status_code == 200 and data.get("code") == 200:
                ok += 1
                logger.info(f"Bark {i}/{ALERT_TIMES} 发送成功")
            else:
                logger.warning(f"Bark {i}/{ALERT_TIMES} 失败: status={response.status_code} body={response.text[:300]}")
        except Exception as e:
            logger.warning(f"Bark {i}/{ALERT_TIMES} 异常: {e}")
        if i < ALERT_TIMES:
            time.sleep(ALERT_GAP_SECONDS)
    return ok == ALERT_TIMES


def format_change_line(changes: dict[str, float]) -> str:
    return " ".join(f"{symbol} {format_pct(changes[symbol])}" for symbol in WATCH_SYMBOLS)


def above_change_min(changes: dict[str, float]) -> list[str]:
    return [symbol for symbol in WATCH_SYMBOLS if changes[symbol] >= CHANGE_1D_MIN]


def load_change_state() -> dict:
    if not os.path.exists(CHANGE_STATE_PATH):
        return {}
    try:
        with open(CHANGE_STATE_PATH, encoding="utf-8") as f:
            state = json.load(f)
        return state if isinstance(state, dict) else {}
    except Exception as e:
        logger.warning(f"读取 1d 上报状态失败: {e}")
        return {}


def change_report_due(state: dict) -> bool:
    last = state.get("lastReportAt")
    if not last:
        return True
    return time.time() - float(last) >= CHANGE_REPORT_INTERVAL


def mark_change_reported(changes: dict[str, float]) -> None:
    payload = {
        "lastReportAt": time.time(),
        "reportedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "changes": {symbol: changes[symbol] for symbol in WATCH_SYMBOLS},
    }
    with open(CHANGE_STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)


def send_change_report(client: httpx.Client, changes: dict[str, float]) -> bool:
    above = above_change_min(changes)
    title = "稳定币 1d 涨幅超过 0.1%"
    body = " ".join(f"{symbol} 1d {format_pct(changes[symbol])}" for symbol in WATCH_SYMBOLS)
    body += "。达到 +0.1% 的是 " + "、".join(above)
    try:
        response = client.post(
            BARK_URL,
            json={"title": title, "body": body, "sound": "update"},
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
        data = response.json() if response.content else {}
        if response.status_code == 200 and data.get("code") == 200:
            logger.info(f"1d Change Bark 发送成功: {body}")
            return True
        logger.warning(f"1d Change Bark 失败: status={response.status_code} body={response.text[:300]}")
    except Exception as e:
        logger.warning(f"1d Change Bark 异常: {e}")
    return False


def main() -> None:
    threshold, once = parse_args(sys.argv)
    logger.info(
        f"告警阈值 {format_threshold(threshold)}；USDT/USDC 1d >= {format_pct(CHANGE_1D_MIN)} 时每 24 小时上报一次"
    )
    mcap_done = already_alerted(threshold)
    if mcap_done and not once:
        logger.info(f"{format_threshold(threshold)} 市值告警已经发过，继续监控 1d Change")

    with curl_requests.Session(impersonate="chrome") as session, httpx.Client(timeout=20) as client:
        while True:
            try:
                summary, changes = fetch_page(session)
                mcap = summary["totalMcapCurrent"]
                logger.info(
                    f"Total Stablecoins Market Cap {format_billions(mcap)} threshold {format_threshold(threshold)} dominance {summary.get('dominance')} | 1d {format_change_line(changes)}"
                )
                if once:
                    return
                if not mcap_done and mcap >= threshold:
                    logger.warning(f"达到告警线: {format_billions(mcap)} >= {format_threshold(threshold)}")
                    if send_bark_burst(client, summary, threshold):
                        mark_alerted(summary, threshold)
                        mcap_done = True
                        logger.info(f"{ALERT_TIMES} 次市值 Bark 已发送，继续监控 1d Change")
                    else:
                        logger.warning("市值 Bark 未全部成功，下一轮继续重试")
                above = above_change_min(changes)
                if above and change_report_due(load_change_state()):
                    logger.warning(f"1d Change 达到上报线: {format_change_line(changes)}")
                    if send_change_report(client, changes):
                        mark_change_reported(changes)
            except Exception as e:
                logger.opt(exception=True).warning(f"本轮检查失败: {e}")
                if once:
                    raise
            time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":
    main()
