"""env_names — env 名的唯一文法真源（location / capability / variant / 渠道覆盖）。

纯函数、零 IO、零网络。`scripts/core/orchestrator.py`（setup 入口闸、load_profile）
与 `scripts/libs/magpie_projection.py`（渲染期投影）都调用这里，避免出现第二套
「差不多」的解析：2026-11-20 批判轮发现投影侧曾自行去方括号 / 转小写 / 忽略空段，
导致 `other-offline-gui`、`PRIMARY-OFFLINE-GUI`、`primary--offline-gui`、
`primary[RelayA]-offline-gui` 在 setup 路径判 False、在投影路径判 True（语义分裂）。

文法（与历史 `_COMPOSITE_PAT` 等价，另显式允许 `[渠道]` 覆写段）::

    LOCATION [ '[' PROVIDER ']' ] [ '-' (online|offline) '-' (gui|nogui|devtools) ]

严格性（全部 `None`，绝不猜测/规范化）：

- 全字面小写：`PRIMARY-OFFLINE-GUI` 不是合法名（magpie 的 id 大小写不敏感，
  env 名保持精确匹配是防止「大小写双胞胎」的一半）；
- 段值精确命中：`primary-offline-junk`（非法 UI）、`other-offline-gui`（非法 location）不解析；
- 单连字符分隔：`primary--offline-gui`（空段）不解析；
- 整体锚定：`primary-offline-gui-extra` 不解析；
- 渠道覆写段只接受 `[\\w+]`（与历史 `_PROVIDER_OVERRIDE_PAT` 同一字符面）。

简写（`home`、`home[RelayA]`、`primary`）解析成「无连通性/无 UI」的 EnvName
（`capability is None`）：这些名字的连通性由 `--offline` 开关或自动探测决定，
不由名字承载——但 location 与渠道覆写仍来自同一套文法。
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass

#: 唯一允许 offline 档的 location 段。
OFFLINE_LOCATION: str = "primary"

#: 合法 location 段（长名在前：正则以 `$` 锚定，回溯只影响可读性）。
LOCATIONS: tuple[str, ...] = ("secondary", "primary", "home", "remote")
#: 旧位置名 → 规范位置名（向后兼容）。
LOCATION_ALIASES: dict[str, str] = {
    "worklite": "secondary",
    "work": "primary",
    "home": "home",
    "wfh": "remote",
}
_ALL_LOCATIONS: tuple[str, ...] = ("secondary", "worklite", "primary", "work", "home", "remote", "wfh")
#: 合法 connectivity 段。
CAPABILITIES: tuple[str, ...] = ("online", "offline")
#: 合法 UI 段。
VARIANTS: tuple[str, ...] = ("gui", "nogui", "devtools")

_LOCATION_ALT = "|".join(_ALL_LOCATIONS)
_CAPABILITY_ALT = "|".join(CAPABILITIES)
_VARIANT_ALT = "|".join(VARIANTS)

#: 唯一文法。`[渠道]` 段可出现在 location 之后、三段式之前（`primary[RelayA]-offline-gui`）。
ENV_NAME_PATTERN = re.compile(
    rf"^(?P<location>{_LOCATION_ALT})"
    rf"(?:\[(?P<provider>\w+)\])?"
    rf"(?:-(?P<capability>{_CAPABILITY_ALT})-(?P<variant>{_VARIANT_ALT}))?$"
)


@dataclass(frozen=True)  # 不用 slots=：3.9 上 dataclass(slots=) 不存在
class EnvName:
    """解析后的 env 名。`capability`/`variant` 为 `None` 表示简写（连通性靠探测）。"""

    raw: str
    location: str
    capability: str | None = None
    variant: str | None = None
    provider_override: str | None = None

    @property
    def composite(self) -> bool:
        """是否三段式（名字里显式声明了 connectivity + UI）。"""
        return self.capability is not None

    @property
    def without_provider(self) -> str:
        """去掉 `[渠道]` 段后的规范名（`primary[RelayA]-offline-gui` → `primary-offline-gui`）。"""
        if self.variant is not None:
            return f"{self.location}-{self.capability}-{self.variant}"
        return self.location


def canonical_location(location: object) -> str:
    """将旧位置名（work/worklite/wfh/home）归一化为规范位置名（primary/secondary/remote/home）。"""
    text = str(location or "").strip().lower()
    return LOCATION_ALIASES.get(text, text)


def parse_env(env_name: object) -> EnvName | None:
    """解析 env 名（兼容旧 location 别名）；不合文法返回 `None`（不抛错、不降级猜测）。"""
    raw = "" if env_name is None else str(env_name)
    match = ENV_NAME_PATTERN.match(raw)
    if match is None:
        return None
    loc = canonical_location(match.group("location"))
    return EnvName(
        raw=raw,
        location=loc,
        capability=match.group("capability"),
        variant=match.group("variant"),
        provider_override=match.group("provider"),
    )


def env_location(env_name: object) -> str | None:
    """location 段（`primary-offline-gui`/`home[RelayA]`/`remote` → 各自 location）；未知 → None。"""
    parsed = parse_env(env_name)
    return parsed.location if parsed is not None else None


def env_capability(env_name: object) -> str:
    """connectivity 段（`online`/`offline`）；简写或不合文法 → 空串。"""
    parsed = parse_env(env_name)
    if parsed is None or parsed.capability is None:
        return ""
    return parsed.capability


def env_variant(env_name: object) -> str | None:
    """UI 段（`gui`/`nogui`/`devtools`）；简写或不合文法 → None。"""
    parsed = parse_env(env_name)
    return parsed.variant if parsed is not None else None


def env_provider_override(env_name: object) -> str | None:
    """`[渠道]` 覆写段（`home[RelayA]` → `RelayA`）；无/不合文法 → None。"""
    parsed = parse_env(env_name)
    return parsed.provider_override if parsed is not None else None


def env_is_offline(env_name: object) -> bool:
    """名字是否显式声明 connectivity=offline（简写恒 False：连通性不由名字承载）。"""
    return env_capability(env_name) == "offline"


def env_is_composite(env_name: object) -> bool:
    """是否三段式 env 名（location + connectivity + UI 全部显式声明）。"""
    parsed = parse_env(env_name)
    return bool(parsed is not None and parsed.composite)


def format_env_name(
    location: str,
    capability: str,
    variant: str,
    provider_override: str | None = None,
) -> str:
    """拼出规范三段式名（`primary` + `offline` + `nogui` → `primary-offline-nogui`）。"""
    override = f"[{provider_override}]" if provider_override else ""
    return f"{location}{override}-{capability}-{variant}"


def reject_offline_env(env_name: str, location: str | None = None) -> None:
    """offline 档只与 primary profile 组合；其余组合打印错误并 SystemExit(2)。

    location 传 None 时按 env 名解析；无法识别（None）按拒绝处理（fail-closed，
    不能证明是 primary 就不许离线）。
    """
    loc = env_location(env_name) if location is None else canonical_location(location)
    if loc == OFFLINE_LOCATION:
        return
    detail = f"location={loc}" if loc else "无法从 env 名识别 location"
    print(
        f"错误: offline 档只支持 primary profile（env='{env_name}'，{detail}）。"
        f"允许形态: primary-offline-gui / primary-offline-nogui / primary-offline-devtools，"
        f"或 location=primary 配 --offline；secondary/home/remote 请用 online 档。",
        file=sys.stderr,
    )
    raise SystemExit(2)
