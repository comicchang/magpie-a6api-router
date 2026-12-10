"""native_providers — 单 JSON 三方中转站/原生 Magpie provider 解析与编译。

真源：`profiles/magpie/providers.json`。
除特殊插件载体（`mify`/`mify-home`/`a6api`）外，所有三方中转站与原生供应商统一在此
单文件声明（API key、多协议端点、原生余额探针 `balanceURL`/`balancePath`/`balanceToken`、
可选多 key 分组 `keyGroups`、可选模型规格 `modelMeta`、可选汇总卡元数据 `station`）。

设计目标：
- 新增普通三方中转站只需往 `profiles/magpie/providers.json` 追加一个 JSON 对象
  （最小 5 行：`id`/`name`/`key`/`chat`/`balanceURL`/`balancePath`），无需改
  `models.yml`、`opencode/providers.json`、`magpie_projection.py` 或 `station_adapters.py`。
- 多 key 分组站点（如 HumanWill、YAN+、ByteCat、ChuanAPI、Jiji）用 `keyGroups`
  声明各分组 key 与模型，投影层自动编译为 Magpie 原生 `key` + `keys` + `accountModels`
  （自动计算 `sha256(key)[:10]` 键 hash，无需手算）。
- 兼容层 `merged_omp_providers(repo_root)` 将 `models.yml`（Mify/A6API）与
  `providers.json`（三方原生 provider）合并为同一只读视图，供投影、价格矩阵、
  回退表校验与一致性测试无缝消费。
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

from scripts.libs import yaml_compat as yaml

MAGPIE_PROVIDERS_REL = ("profiles", "magpie", "providers.json")
OMP_MODELS_REL = ("profiles", "omp", "models.yml")

# dotai 扩展编排字段：落盘给 Magpie 运行时前必须剥离，不污染原生 schema。
AUTHORING_KEYS = frozenset({"keyGroups", "modelMeta", "station", "providerAlias", "allowedModelPrefixes"})

# Magpie 原生 provider 元信息字段：从模板原样透传到编译后的 providers.json 条目。
MAGPIE_NATIVE_PASSTHROUGH_KEYS = (
    "icon",
    "preset",
    "baseAPI",
    "decide",
    "freeOnly",
    "hiddenDrawers",
    "catalog",
    "website",
    "keysUrl",
    "modelsURL",
    "listOff",
    "codexAsSent",
    "billing",
    "magpieUserAgent",
    "balanceURL",
    "balancePath",
    "balanceMethod",
    "balanceToken",
)

# API 协议 → Magpie providers.json 端点字段名（与 magpie_projection.API_TO_MAGPIE_URL_FIELD 同口径）
_API_TO_URL_FIELD: dict[str, str] = {
    "openai-completions": "chat",
    "openai-responses": "responses",
    "anthropic-messages": "anthropic",
    "google-generative-ai": "gemini",
}

_URL_FIELD_TO_DEFAULT_API: tuple[tuple[str, str], ...] = (
    ("responses", "openai-responses"),
    ("chat", "openai-completions"),
    ("anthropic", "anthropic-messages"),
    ("gemini", "google-generative-ai"),
)


def magpie_key_id(key: str) -> str:
    """计算 Magpie 原生 `accountModels` / `keySpendCaps` / `keyPriceRates` 使用的 10 位 key hash。"""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:10]


def load_native_providers_doc(repo_root: Path) -> dict[str, Any]:
    """读取 `profiles/magpie/providers.json`（缺失返回空骨架，格式错误显式抛错）。"""
    path = Path(repo_root).joinpath(*MAGPIE_PROVIDERS_REL)
    if not path.is_file():
        return {"providers": [], "groups": [], "noAutoGroups": True}
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{path} 顶层必须为 JSON object，实际={type(raw).__name__}")
    return raw


def strip_authoring_keys(entry: Mapping[str, Any]) -> dict[str, Any]:
    """剥离 dotai 编排字段，返回纯 Magpie 原生 providers.json 条目。"""
    return {k: copy.deepcopy(v) for k, v in entry.items() if k not in AUTHORING_KEYS}


def load_allowed_model_prefixes(repo_root: Path) -> dict[str, tuple[str, ...]]:
    """从 `profiles/magpie/providers.json` 提取各 provider 的 `allowedModelPrefixes`（全小写规范化）。"""
    doc = load_native_providers_doc(repo_root)
    out: dict[str, tuple[str, ...]] = {}
    for entry in doc.get("providers") or []:
        if not isinstance(entry, Mapping):
            continue
        pid = str(entry.get("id") or "").strip().lower()
        raw = entry.get("allowedModelPrefixes")
        if pid and isinstance(raw, list):
            prefixes = tuple(str(p).strip().lower() for p in raw if isinstance(p, str) and p.strip())
            if prefixes:
                out[pid] = prefixes
    return out


def _infer_base_url(entry: Mapping[str, Any], api: str) -> str:
    """从 Magpie 端点字段推导对应 API 的 baseUrl。"""
    field = _API_TO_URL_FIELD.get(api)
    if field and isinstance(entry.get(field), str) and entry[field].strip():
        return str(entry[field]).strip()
    for candidate_field, _ in _URL_FIELD_TO_DEFAULT_API:
        val = entry.get(candidate_field)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


def _infer_default_api(entry: Mapping[str, Any]) -> str:
    """从 Magpie 端点字段推导默认协议（chat/responses/anthropic/gemini）。"""
    for field, api in (
        ("chat", "openai-completions"),
        ("responses", "openai-responses"),
        ("anthropic", "anthropic-messages"),
        ("gemini", "google-generative-ai"),
    ):
        if isinstance(entry.get(field), str) and entry[field].strip():
            return api
    return "openai-completions"


def _meta_to_omp_model(mid: str, meta: Mapping[str, Any]) -> dict[str, Any]:
    """单条 `modelMeta` / `keyGroups[*].models[mid]` → OMP models.yml 兼容模型 dict。"""
    model_id = str(meta.get("id") or mid)
    out: dict[str, Any] = {
        "id": model_id,
        "name": str(meta.get("name") or mid),
    }
    if "api" in meta and meta["api"]:
        out["api"] = str(meta["api"])
    if "baseUrl" in meta and meta["baseUrl"]:
        out["baseUrl"] = str(meta["baseUrl"])
    if "reasoning" in meta:
        out["reasoning"] = bool(meta["reasoning"])
    else:
        out["reasoning"] = False
    if "input" in meta and isinstance(meta["input"], list):
        out["input"] = list(meta["input"])
    elif "image" in meta:
        out["input"] = ["text", "image"] if meta["image"] else ["text"]
    else:
        out["input"] = ["text"]
    if "context" in meta:
        out["contextWindow"] = int(meta["context"])
    elif "contextWindow" in meta:
        out["contextWindow"] = int(meta["contextWindow"])
    if "maxOutput" in meta:
        out["maxTokens"] = int(meta["maxOutput"])
    elif "maxTokens" in meta:
        out["maxTokens"] = int(meta["maxTokens"])
    if "cost" in meta and isinstance(meta["cost"], Mapping):
        out["cost"] = copy.deepcopy(dict(meta["cost"]))
    for passthrough in (
        "limitsPinned",
        "maxContextWindow",
        "thinking",
        "compat",
        "omitMaxOutputTokens",
        "imageInputDecoder",
        "tokenizer",
        "supportsTools",
        "premiumMultiplier",
        "unavailable",
        "_note",
        "note",
    ):
        if passthrough in meta and meta[passthrough] is not None:
            out[passthrough] = copy.deepcopy(meta[passthrough])
    return out


def has_registry_models(entry: Mapping[str, Any]) -> bool:
    """该 providers.json 条目是否携带 dotai 模型注册信息（`keyGroups` 或 `modelMeta`）。"""
    return bool(entry.get("keyGroups") or entry.get("modelMeta"))


def extract_native_omp_blocks(providers_doc: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """将 `profiles/magpie/providers.json` 中声明了 `keyGroups` 或 `modelMeta` 的条目
    转换为与 `profiles/omp/models.yml#providers` 同构的只读视图。

    纯原生条目（如 `opencode-go` 或仅配 `id`/`key`/`chat`/`balanceURL` 的极简新站）
    不生成合成块，原样由 Magpie 原生目录和启动期拉取承载。
    """
    blocks: dict[str, dict[str, Any]] = {}
    for entry in providers_doc.get("providers") or []:
        if not isinstance(entry, Mapping):
            continue
        uid = str(entry.get("id") or "").strip()
        if not uid or not has_registry_models(entry):
            continue
        display_name = str(entry.get("name") or uid)
        shared_headers = entry.get("headers") if isinstance(entry.get("headers"), Mapping) else None

        key_groups = entry.get("keyGroups")
        if isinstance(key_groups, list) and key_groups:
            for gidx, grp in enumerate(key_groups):
                if not isinstance(grp, Mapping):
                    raise ValueError(f"providers.json#{uid}.keyGroups[{gidx}] 必须为 object")
                gid = str(grp.get("id") or "").strip()
                if not gid:
                    raise ValueError(f"providers.json#{uid}.keyGroups[{gidx}] 缺少 id")
                if gid in blocks:
                    raise ValueError(f"providers.json 重复的 keyGroup id: {gid}")
                api = str(grp.get("api") or _infer_default_api(entry))
                base_url = str(grp.get("baseUrl") or _infer_base_url(entry, api))
                api_key = str(grp.get("key") or entry.get("key") or "")
                block: dict[str, Any] = {
                    "displayName": display_name,
                    "baseUrl": base_url,
                    "apiKey": api_key,
                    "api": api,
                    "models": [],
                    "_nativeUid": uid,
                }
                if grp.get("authHeader"):
                    block["authHeader"] = True
                if grp.get("claudeCodeFormat"):
                    block["claudeCodeFormat"] = True
                grp_headers = grp.get("headers") if isinstance(grp.get("headers"), Mapping) else shared_headers
                if grp_headers:
                    block["headers"] = copy.deepcopy(dict(grp_headers))
                raw_models = grp.get("models")
                if isinstance(raw_models, Mapping):
                    for mid, meta in raw_models.items():
                        if not isinstance(meta, Mapping):
                            raise ValueError(f"providers.json#{uid}.keyGroups.{gid}.models.{mid} 必须为 object")
                        block["models"].append(_meta_to_omp_model(str(mid), meta))
                elif isinstance(raw_models, list):
                    model_meta = entry.get("modelMeta") if isinstance(entry.get("modelMeta"), Mapping) else {}
                    for mid in raw_models:
                        mkey = str(mid)
                        meta = model_meta.get(mkey)
                        if isinstance(meta, Mapping):
                            block["models"].append(_meta_to_omp_model(mkey, meta))
                        else:
                            block["models"].append({"id": mkey, "name": mkey})
                else:
                    raise ValueError(f"providers.json#{uid}.keyGroups.{gid}.models 必须为 object 或 array")
                blocks[gid] = block
            continue

        model_meta = entry.get("modelMeta")
        if isinstance(model_meta, Mapping) and model_meta:
            alias = str(entry.get("providerAlias") or uid)
            if alias in blocks:
                raise ValueError(f"providers.json 重复的 provider 标识: {alias}")
            api = str(entry.get("api") or _infer_default_api(entry))
            base_url = str(entry.get("baseUrl") or _infer_base_url(entry, api))
            api_key = str(entry.get("key") or "")
            block = {
                "displayName": display_name,
                "baseUrl": base_url,
                "apiKey": api_key,
                "api": api,
                "models": [],
                "_nativeUid": uid,
            }
            if entry.get("authHeader"):
                block["authHeader"] = True
            if shared_headers:
                block["headers"] = copy.deepcopy(dict(shared_headers))
            for mid, meta in model_meta.items():
                if not isinstance(meta, Mapping):
                    raise ValueError(f"providers.json#{uid}.modelMeta.{mid} 必须为 object")
                block["models"].append(_meta_to_omp_model(str(mid), meta))
            blocks[alias] = block

    return blocks


def extract_native_disabled_uids(providers_doc: Mapping[str, Any]) -> frozenset[str]:
    """返回 `profiles/magpie/providers.json` 中声明了 `off: true` 的 provider uid 集合（全小写）。"""
    out: set[str] = set()
    for entry in providers_doc.get("providers") or []:
        if isinstance(entry, Mapping) and entry.get("off") is True:
            uid = str(entry.get("id") or "").strip().lower()
            if uid:
                out.add(uid)
    return frozenset(out)


def extract_native_provider_meta(providers_doc: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """按小写 uid 索引 `profiles/magpie/providers.json` 原始条目（供投影合并原生字段）。"""
    out: dict[str, dict[str, Any]] = {}
    for entry in providers_doc.get("providers") or []:
        if not isinstance(entry, Mapping):
            continue
        uid = str(entry.get("id") or "").strip().lower()
        if uid and uid not in out:
            out[uid] = dict(entry)
    return out


def extract_native_display_names(providers_doc: Mapping[str, Any]) -> dict[str, str]:
    """按小写 uid 返回展示名映射。"""
    out: dict[str, str] = {}
    for entry in providers_doc.get("providers") or []:
        if not isinstance(entry, Mapping):
            continue
        uid = str(entry.get("id") or "").strip().lower()
        name = str(entry.get("name") or "").strip()
        if uid and name:
            out[uid] = name
    return out


def extract_native_usage_sites(
    providers_doc: Mapping[str, Any],
) -> tuple[dict[str, tuple[str, str, str | None, str]], list[str]]:
    """从 `providers.json[*].station` 提取 `relay-usage` 多账号卡站点表。

    返回 `(sites_by_uid, ordered_card_uids)`，形状与历史 `_RELAY_USAGE_SITES` /
    `_USAGE_CARD_SITES` 一致：
        sites_by_uid[uid] = (station_id, console_base, key_env, family)
    """
    sites: dict[str, tuple[str, str, str | None, str]] = {}
    card_uids: list[str] = []
    for entry in providers_doc.get("providers") or []:
        if not isinstance(entry, Mapping):
            continue
        uid = str(entry.get("id") or "").strip().lower()
        st = entry.get("station")
        if not uid or not isinstance(st, Mapping):
            continue
        station_id = str(st.get("id") or uid).strip()
        console_base = str(st.get("consoleBase") or "").strip()
        key_env_raw = st.get("keyEnv")
        key_env = str(key_env_raw).strip() if isinstance(key_env_raw, str) and key_env_raw.strip() else None
        family = str(st.get("family") or "newapi").strip()
        sites[uid] = (station_id, console_base, key_env, family)
        if st.get("usageCard") is True:
            card_uids.append(uid)
    return sites, card_uids


def merged_omp_providers(repo_root: Path) -> dict[str, dict[str, Any]]:
    """合并 `profiles/omp/models.yml#providers` 与 `profiles/magpie/providers.json` 的全部 provider 块。

    若同一 provider 块名同时出现在两份文件，显式抛 ValueError（fail-closed，禁止双源冲突）。
    """
    root = Path(repo_root)
    models_path = root.joinpath(*OMP_MODELS_REL)
    models_doc = yaml.safe_load(models_path.read_text(encoding="utf-8")) or {}
    omp_providers = dict(models_doc.get("providers") or {})
    native_blocks = extract_native_omp_blocks(load_native_providers_doc(root))
    overlap = sorted(set(omp_providers) & set(native_blocks))
    if overlap:
        raise ValueError(
            f"provider 块同时存在于 models.yml 与 magpie/providers.json（禁止双源重复声明）: {overlap}"
        )
    merged = dict(omp_providers)
    merged.update(native_blocks)
    return merged


def merged_disabled_uids(repo_root: Path) -> frozenset[str]:
    """合并 `models.yml#disabledProviders` 与 `magpie/providers.json` 中 `off: true` 的停用 uid。"""
    root = Path(repo_root)
    models_path = root.joinpath(*OMP_MODELS_REL)
    models_doc = yaml.safe_load(models_path.read_text(encoding="utf-8")) or {}
    from_yml = {
        str(v).strip().lower()
        for v in (models_doc.get("disabledProviders") or [])
        if isinstance(v, str) and v.strip()
    }
    from_json = extract_native_disabled_uids(load_native_providers_doc(root))
    return frozenset(from_yml | set(from_json))
