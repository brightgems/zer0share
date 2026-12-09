from dataclasses import dataclass
from pathlib import Path
import re
import tomllib


@dataclass(frozen=True)
class WeComNotifierConfig:
    enabled: bool
    webhook_url: str


@dataclass(frozen=True)
class FeishuNotifierConfig:
    enabled: bool
    webhook_url: str


@dataclass(frozen=True)
class NotifierConfig:
    enabled: bool
    wecom: WeComNotifierConfig
    feishu: FeishuNotifierConfig
    # 成功消息每天汇总一次推送的时间（HH:MM）；空字符串表示每次成功都立即推送
    digest_time: str = "18:10"


@dataclass(frozen=True)
class NewsConfig:
    """新闻接口可以用另一个 Tushare 账号（需要单独开通新闻权限）；未配置时沿用主账号。"""

    token: str
    http_url: str
    request_sleep_seconds: float
    with_content: bool  # major_news 是否存正文（整页 HTML，体积大）


@dataclass(frozen=True)
class QualityConfig:
    enabled: bool
    mode: str
    markets: list[str]
    notify_on: list[str]


@dataclass(frozen=True)
class Config:
    tushare_token: str
    tushare_http_url: str
    data_dir: Path
    db_path: Path
    log_path: Path
    schedule: dict[str, str]  # table_name → "HH:MM"
    wecom_webhook_url: str
    notifier_enabled: bool
    notifier: NotifierConfig
    quality: QualityConfig
    news: NewsConfig


def _parse_news(raw: dict) -> NewsConfig:
    raw_news = raw.get("tushare_news", {})
    return NewsConfig(
        token=str(raw_news.get("token") or raw["tushare"]["token"]),
        http_url=str(raw_news.get("http_url", "http://api.tushare.pro")),
        request_sleep_seconds=float(raw_news.get("request_sleep_seconds", 0.5)),
        with_content=bool(raw_news.get("with_content", False)),
    )


def _parse_schedule(raw_scheduler: dict) -> dict[str, str]:
    schedule = {}
    pattern = re.compile(r"^\d{1,2}:\d{2}$")
    for table, time_str in raw_scheduler.items():
        if not isinstance(time_str, str) or not pattern.match(time_str):
            raise ValueError(f"调度时间格式错误 ({table}): 期望 'HH:MM', 得到 {time_str!r}")
        hour, minute = int(time_str.split(":")[0]), int(time_str.split(":")[1])
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError(f"调度时间格式错误 ({table}): 期望 'HH:MM', 得到 {time_str!r}")
        schedule[table] = time_str
    return schedule


def _parse_notifier(raw: dict) -> NotifierConfig:
    raw_notifier = raw.get("notifier", {})
    enabled = bool(raw_notifier.get("enabled", False))
    raw_wecom = raw_notifier.get("wecom", {})
    raw_feishu = raw_notifier.get("feishu", {})
    legacy_wecom_url = str(raw_notifier.get("wecom_webhook_url", ""))
    legacy_webhook_url = str(raw_notifier.get("webhook_url", ""))

    wecom_url = str(raw_wecom.get("webhook_url", legacy_wecom_url))
    feishu_url = str(raw_feishu.get("webhook_url", legacy_webhook_url))
    return NotifierConfig(
        enabled=enabled,
        wecom=WeComNotifierConfig(
            enabled=bool(raw_wecom.get("enabled", enabled and bool(wecom_url))),
            webhook_url=wecom_url,
        ),
        feishu=FeishuNotifierConfig(
            enabled=bool(raw_feishu.get("enabled", enabled and bool(feishu_url))),
            webhook_url=feishu_url,
        ),
        digest_time=_parse_digest_time(raw_notifier.get("digest_time", "18:10")),
    )


def _parse_digest_time(value) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    try:
        hour, minute = (int(x) for x in text.split(":"))
    except ValueError:
        raise ValueError(f"notifier.digest_time 格式错误: 期望 'HH:MM', 得到 {value!r}") from None
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"notifier.digest_time 格式错误: 期望 'HH:MM', 得到 {value!r}")
    return text


def _parse_quality(raw_quality: dict | None) -> QualityConfig:
    raw_quality = raw_quality or {}
    return QualityConfig(
        enabled=bool(raw_quality.get("enabled", False)),
        mode=str(raw_quality.get("mode", "daily")),
        markets=list(raw_quality.get("markets", ["stock", "index", "etf", "futures", "options"])),
        notify_on=list(raw_quality.get("notify_on", ["warn", "fail"])),
    )


def _parse_wecom_notifier(raw_notifier: dict) -> tuple[str, bool]:
    if "wecom_webhook_url" in raw_notifier:
        return raw_notifier["wecom_webhook_url"], bool(raw_notifier["enabled"])

    raw_wecom = raw_notifier.get("wecom", {})
    webhook_url = raw_wecom.get("webhook_url", "")
    enabled = bool(raw_notifier.get("enabled", False)) and bool(raw_wecom.get("enabled", False))
    return webhook_url, enabled
def load_config(path: Path = Path("config/settings.toml")) -> Config:
    if not path.exists():
        raise FileNotFoundError(f"配置文件不存在: {path}")
    try:
        with open(path, "rb") as f:
            raw = tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"配置文件格式错误: {e}") from e
    try:
        notifier = _parse_notifier(raw)
        wecom_webhook_url, notifier_enabled = _parse_wecom_notifier(raw["notifier"])
        return Config(
            tushare_http_url=raw["tushare"].get("http_url", ""),
            tushare_token=raw["tushare"]["token"],
            data_dir=Path(raw["paths"]["data_dir"]),
            db_path=Path(raw["paths"]["db_path"]),
            log_path=Path(raw["paths"]["log_path"]),
            schedule=_parse_schedule(raw["scheduler"]),
            wecom_webhook_url=wecom_webhook_url,
            notifier_enabled=notifier_enabled,
            notifier=notifier,
            quality=_parse_quality(raw.get("quality")),
            news=_parse_news(raw),
        )
    except KeyError as e:
        raise KeyError(f"配置文件缺少必要字段: {e}") from e
