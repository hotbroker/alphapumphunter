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
STATE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stablecoin_mcap_alert_state.json")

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


def fetch_summary(session: curl_requests.Session) -> dict:
    response = session.get(PAGE_URL, headers=HEADERS, timeout=40)
    if response.status_code != 200:
        raise RuntimeError(f"页面状态 {response.status_code}")
    match = NEXT_DATA_RE.search(response.text)
    if not match:
        raise RuntimeError("页面没有 __NEXT_DATA__，读不到 Total Stablecoins Market Cap")
    page = json.loads(match.group(1))
    summary = page["props"]["pageProps"]["defaultChartData"]["summary"]
    summary["totalMcapCurrent"] = float(summary["totalMcapCurrent"])
    return summary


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


def main() -> None:
    threshold, once = parse_args(sys.argv)
    logger.info(f"告警阈值 {format_threshold(threshold)}")
    if already_alerted(threshold) and not once:
        logger.info(f"{format_threshold(threshold)} 告警已经发过，退出。删掉 stablecoin_mcap_alert_state.json 可重新监控")
        return

    with curl_requests.Session(impersonate="chrome") as session, httpx.Client(timeout=20) as client:
        while True:
            try:
                summary = fetch_summary(session)
                mcap = summary["totalMcapCurrent"]
                logger.info(
                    f"Total Stablecoins Market Cap {format_billions(mcap)} threshold {format_threshold(threshold)} dominance {summary.get('dominance')}"
                )
                if once:
                    return
                if mcap >= threshold:
                    logger.warning(f"达到告警线: {format_billions(mcap)} >= {format_threshold(threshold)}")
                    if send_bark_burst(client, summary, threshold):
                        mark_alerted(summary, threshold)
                        logger.info(f"{ALERT_TIMES} 次 Bark 已发送，监控结束")
                        return
                    logger.warning("Bark 未全部成功，下一轮继续重试")
            except Exception as e:
                logger.opt(exception=True).warning(f"本轮检查失败: {e}")
                if once:
                    raise
            time.sleep(CHECK_INTERVAL)


if __name__ == "__main__":
    main()
