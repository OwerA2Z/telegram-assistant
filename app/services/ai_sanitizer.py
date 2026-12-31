from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Any, Iterable, Optional

_CTRL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]+")

# 按 PRD 2.2.3 + CR-01 固定顺序执行的脱敏正则管线
_SENSITIVE_KEY_STEM = (
    r"(?:[A-Za-z0-9]+[-_])*"
    r"(?:token|secret|password|passwd|session(?:[-_](?:data|id))?|"
    r"api[-_]?key|apikey|api[-_]?hash|authorization|bearer|"
    r"chat[-_]?id|invite[-_]?link|lock[-_]?token|execution[-_]?token)"
)

_QUOTED_AUTH_SCHEME_RE = re.compile(
    rf"(?i)([\"']{_SENSITIVE_KEY_STEM}[\"'])\s*[:：=]\s*(?:bearer|basic|token|digest)\s+[^\s,，;；\"'`}}\]]+"
)
_AUTH_SCHEME_RE = re.compile(
    rf"(?i)(?<![A-Za-z0-9_-]){_SENSITIVE_KEY_STEM}"
    r"\s*(?:[:：=]\s*|\s+)(?:bearer|basic|token|digest)\s+[^\s,，;；\"'`}\]]+"
)
_ZH_AUTH_SCHEME_RE = re.compile(
    r"(?i)(鉴权|认证|授权|密码|密钥|口令|令牌|会话凭据|凭证)\s*[:：=]\s*(?:bearer|basic|token|digest)\s+[^\s,，。;；\"'`}\]]+"
)
_QUOTED_SECRET_KV_RE = re.compile(
    rf"(?i)([\"']{_SENSITIVE_KEY_STEM}[\"'])\s*[:：=]\s*(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,，;；\"'`}}\]]+)"
)
_SECRET_KV_RE = re.compile(
    rf"(?i)(?<![A-Za-z0-9_-])({_SENSITIVE_KEY_STEM})\s*[:：=]\s*(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,，;；\"'`}}\]]+)"
)
_ZH_SECRET_KV_RE = re.compile(
    r"(密码|密钥|口令|令牌|会话凭据|凭证|手机号|电话)\s*[:：=]\s*(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,，。;；\"'`}\]]+)"
)
_BEARER_RE = re.compile(r"(?i)(?<![A-Za-z0-9_-])bearer\s+[^\s,，;；\"'`}\]]+")
_SPACE_CRED_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_-])(basic|(?:[A-Za-z0-9]+[-_])*(?:token|secret|password|passwd|"
    r"session(?:[-_](?:data|id))?|apikey|api[-_]?key|api[-_]?hash|authorization))\s+[^\s,，;；\"'`}\]]+"
)
# Telegram Bot URL (/bot<digits>:<token>) 无词边界场景优先拦截，再拦截独立 Bot Token
_TG_BOT_URL_TOKEN_RE = re.compile(r"(?i)(/bot)\d{6,12}:[A-Za-z0-9_-]{20,}(?![A-Za-z0-9_-])")
_TG_BOT_TOKEN_RE = re.compile(r"(?i)(?:(?<=bot)|(?<!\d))\d{8,12}:[A-Za-z0-9_-]{30,}(?![A-Za-z0-9_-])")
_API_KEY_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?:sk-[A-Za-z0-9_-]{10,}|app-[A-Za-z0-9_-]{12,}|ghp_[A-Za-z0-9]{20,}|"
    r"gho_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|"
    r"AIza[0-9A-Za-z_-]{20,})(?![A-Za-z0-9_-])"
)
_JWT_RE = re.compile(r"(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?![A-Za-z0-9_-])")
_CN_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+\d{1,3}[\s-]?)?1[3-9]\d[\s-]?\d{4}[\s-]?\d{4}(?!\d)"
)
_INTL_PHONE_RE = re.compile(
    r"(?<!\d)\+\d{1,3}[\s-]?\d{2,4}[\s-]?\d{3,4}[\s-]?\d{3,4}(?!\d)"
)
_TG_INVITE_LINK_RE = re.compile(
    r"(?i)(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)[A-Za-z0-9_-]+"
)
_SUPERGROUP_CHAT_ID_RE = re.compile(r"(?<!\d)-100\d{7,}(?!\d)")
# 自由文本中非 Bot 真人 @username（保留以 bot 结尾的机器人标识以便排查 bot_identifier）
_NON_BOT_AT_USERNAME_RE = re.compile(
    r"(?<![A-Za-z0-9_.])@(?!([A-Za-z][A-Za-z0-9_]*bot)(?![A-Za-z0-9_]))[A-Za-z][A-Za-z0-9_]{3,31}(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

_SENSITIVE_DICT_KEY_RE = re.compile(
    r"(?i)(?:^|[-_])(?:token|secret|password|passwd|session(?:[-_](?:data|id))?|"
    r"api[-_]?key|apikey|api[-_]?hash|authorization|bearer|phone|chat[-_]?id|"
    r"invite[-_]?link|lock[-_]?token|execution[-_]?token)(?:$|[-_])|(?:密码|密钥|口令|令牌|手机号)"
)


@dataclass
class AccountIdentityHints:
    """本批日志关联的己方账号隐私标识（仅驻留内存用于精确替换，绝不序列化出网）。"""

    phones: set[str] = field(default_factory=set)
    phone_digits: set[str] = field(default_factory=set)
    usernames: set[str] = field(default_factory=set)

    def add_phone(self, raw_phone: Optional[str]) -> None:
        if not raw_phone:
            return
        cleaned = raw_phone.strip()
        if len(cleaned) >= 5:
            self.phones.add(cleaned)
        digits = re.sub(r"[^\d]", "", cleaned)
        if len(digits) >= 7:
            self.phones.add(digits)
            self.phone_digits.add(digits)
            if cleaned.startswith("+"):
                self.phones.add(f"+{digits}")
            # 中国号段兼容去 86 前缀匹配
            if digits.startswith("86") and len(digits) == 13:
                local_cn = digits[2:]
                self.phones.add(local_cn)
                self.phone_digits.add(local_cn)

    def add_username(self, raw_username: Optional[str]) -> None:
        if not raw_username:
            return
        cleaned = raw_username.strip().lstrip("@")
        if len(cleaned) >= 3:
            self.usernames.add(cleaned)


def format_account_alias(account_id: Optional[int]) -> str:
    if account_id is None:
        return "未知账号"
    return f"账号#{account_id}"


def format_group_alias(group_id: Optional[int]) -> str:
    if group_id is None:
        return "未知群组"
    return f"群组#{group_id}"


def _redact_account_hints(text: str, hints: Optional[AccountIdentityHints]) -> str:
    if not hints or not text:
        return text

    result = text
    # 1. 精确替换本批己方手机号（按长度降序避免前缀部分替换）
    for phone in sorted(hints.phones, key=len, reverse=True):
        if phone:
            pattern = re.compile(rf"(?<!\d){re.escape(phone)}(?!\d)")
            result = pattern.sub("[REDACTED_ACCOUNT]", result)

    # 2. 精确替换本批己方 username（兼容带或不带 @ 前缀，大小写不敏感）
    for username in sorted(hints.usernames, key=len, reverse=True):
        if len(username) >= 3:
            pattern = re.compile(
                rf"(?<![A-Za-z0-9_])@?{re.escape(username)}(?![A-Za-z0-9_])",
                re.IGNORECASE,
            )
            result = pattern.sub("[REDACTED_ACCOUNT]", result)

    return result


def sanitize_text(
    raw: Optional[str],
    *,
    hints: Optional[AccountIdentityHints] = None,
    extra_secrets: Iterable[str] = (),
) -> Optional[str]:
    """对任意即将出网或对外预览的文本执行不可绕过的顺序化脱敏。"""
    if raw is None:
        return None
    cleaned = _CTRL_CHARS_RE.sub(" ", str(raw))

    # 0. 显式传入的额外高敏串（如 DIFY_API_KEY / DIFY_BASE_URL）优先清除
    for secret in sorted(
        {s.strip() for s in extra_secrets if isinstance(s, str) and s.strip()},
        key=len,
        reverse=True,
    ):
        cleaned = cleaned.replace(secret, "[REDACTED]")

    # 1. 本批己方账号 phone / username 精确替换
    cleaned = _redact_account_hints(cleaned, hints)

    # 2. 复合鉴权方案（支持前缀/连字符/引号键/中英文冒号，优先完整吞掉方案名与不透明凭据）
    cleaned = _QUOTED_AUTH_SCHEME_RE.sub(r'\1: "[REDACTED_AUTH]"', cleaned)
    cleaned = _AUTH_SCHEME_RE.sub("[REDACTED_AUTH]", cleaned)
    cleaned = _ZH_AUTH_SCHEME_RE.sub(r"\1=[REDACTED_AUTH]", cleaned)

    # 3. 通用密钥键值（含带前缀/连字符英文键、JSON 引号键、及中文紧邻键值）
    cleaned = _QUOTED_SECRET_KV_RE.sub(r'\1: "[REDACTED]"', cleaned)
    cleaned = _SECRET_KV_RE.sub(r"\1=[REDACTED]", cleaned)
    cleaned = _ZH_SECRET_KV_RE.sub(r"\1=[REDACTED]", cleaned)

    # 4. 独立 Bearer 凭据
    cleaned = _BEARER_RE.sub("Bearer [REDACTED]", cleaned)

    # 5. 双词凭据
    cleaned = _SPACE_CRED_RE.sub(r"\1 [REDACTED]", cleaned)

    # 6. Telegram Bot URL (/bot<id>:<token>) 与独立 Bot Token
    cleaned = _TG_BOT_URL_TOKEN_RE.sub(r"\1[REDACTED_BOT_TOKEN]", cleaned)
    cleaned = _TG_BOT_TOKEN_RE.sub("[REDACTED_BOT_TOKEN]", cleaned)

    # 7. 常见 API Key 前缀
    cleaned = _API_KEY_PREFIX_RE.sub("[REDACTED_API_KEY]", cleaned)

    # 8. JWT 令牌
    cleaned = _JWT_RE.sub("[REDACTED_JWT]", cleaned)

    # 9. 手机号（含国际区号）
    cleaned = _CN_PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
    cleaned = _INTL_PHONE_RE.sub("[REDACTED_PHONE]", cleaned)

    # 10. Telegram 邀请链接、超级群 Chat ID 与非 Bot 真人 @username
    cleaned = _TG_INVITE_LINK_RE.sub("[REDACTED_INVITE_LINK]", cleaned)
    cleaned = _SUPERGROUP_CHAT_ID_RE.sub("[REDACTED_CHAT_ID]", cleaned)
    cleaned = _NON_BOT_AT_USERNAME_RE.sub("[REDACTED_USERNAME]", cleaned)

    return cleaned


def sanitize_structured_value(
    value: Any,
    *,
    hints: Optional[AccountIdentityHints] = None,
) -> Any:
    """递归脱敏字典/列表（用于 extracted_vars 等结构化数据，含数字型手机号 hints 匹配）。"""
    if value is None:
        return None
    if isinstance(value, dict):
        sanitized_dict: dict[str, Any] = {}
        for k, v in value.items():
            key_str = sanitize_text(str(k), hints=hints) or ""
            if _SENSITIVE_DICT_KEY_RE.search(str(k)):
                sanitized_dict[key_str] = "[REDACTED]"
            else:
                sanitized_dict[key_str] = sanitize_structured_value(v, hints=hints)
        return sanitized_dict
    if isinstance(value, (list, tuple)):
        return [sanitize_structured_value(item, hints=hints) for item in value]
    if isinstance(value, str):
        return sanitize_text(value, hints=hints)
    if isinstance(value, (int, float, bool)):
        if isinstance(value, int) and not isinstance(value, bool):
            as_str = str(value)
            digits_only = as_str.lstrip("-")
            if hints and (as_str in hints.phones or digits_only in hints.phone_digits):
                return "[REDACTED_ACCOUNT]"
            if _SUPERGROUP_CHAT_ID_RE.fullmatch(as_str):
                return "[REDACTED_CHAT_ID]"
            if _CN_PHONE_RE.fullmatch(as_str):
                return "[REDACTED_PHONE]"
        return value
    return sanitize_text(str(value), hints=hints)


def sanitize_preview_text(
    raw: Optional[str],
    *,
    max_len: int = 500,
    hints: Optional[AccountIdentityHints] = None,
    extra_secrets: Iterable[str] = (),
) -> Optional[str]:
    """生成降级态脱敏预览文本，严格保证总长度 <= max_len。"""
    if raw is None:
        return None
    cleaned = sanitize_text(raw, hints=hints, extra_secrets=extra_secrets)
    if cleaned is None:
        return None
    cleaned = cleaned.strip()
    if not cleaned:
        return None
    if max_len <= 0:
        return ""
    if len(cleaned) <= max_len:
        return cleaned
    if max_len <= 3:
        return cleaned[:max_len]
    return cleaned[: max_len - 3] + "..."
