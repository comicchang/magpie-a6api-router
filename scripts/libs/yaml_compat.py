"""纯 Python YAML 子集实现 — 覆盖项目配置文件所需的 safe_load / dump。

支持的 YAML 特性：
  - 块映射（key: value，缩进嵌套）
  - 块序列（- item，缩进嵌套）
  - 流映射 {k: v, k2: v2}（可跨行；流内允许注释、引号键、空集合、嵌套）
  - 流序列 [a, b, c]（同上）
  - 标量：str / int / float / bool / null
  - 引号字符串（单引号 / 双引号）
  - 注释（# ...）
  - 多行文字块（| / >）

不支持（项目配置文件不需要）：
  - 锚点 & 别名 *
  - 标签 !!tag
  - 多文档 ---
  - 复杂键（用冒号/问号开头的键）
"""
from __future__ import annotations

import json
import math
import re
from typing import Any, TextIO

__all__ = ["safe_load", "dump", "safe_dump", "YAMLDecodeError", "YAMLError"]


class YAMLDecodeError(ValueError):
    """YAML 子集解析失败或遇到未支持语法时显式报错（fail-closed）。"""


YAMLError = YAMLDecodeError

_UNSUPPORTED_PREFIX_RE = re.compile(r"^(?:&[^\s,\]}]+|\*[^\s,\]}]+|!![^\s]+)(?:\s|$)")

# ── 标量解析 ────────────────────────────────────────────────

_BOOL_MAP = {
    "true": True, "false": False,
    "yes": True, "no": False,
    "on": True, "off": False,
}

_NULL_SET = {"null", "~", ""}

_FLOAT_RE = re.compile(
    r"^[-+]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][-+]?\d+)?$"
)


def _parse_scalar(text: str) -> Any:
    """将 YAML 标量字符串转为 Python 值。"""
    s = text.strip()
    if not s:
        return ""
    # 特殊浮点值（.inf / .nan）— 必须在 null/bool 检查之前
    sl = s.lower()
    if sl in (".inf", "+.inf"):
        return math.inf
    if sl == "-.inf":
        return -math.inf
    if sl == ".nan":
        return math.nan
    # null
    if sl in _NULL_SET:
        return None
    # bool
    if sl in _BOOL_MAP:
        return _BOOL_MAP[sl]
    # int
    if re.match(r"^[-+]?\d+$", s):
        try:
            return int(s)
        except ValueError:
            pass
    # float
    if _FLOAT_RE.match(s):
        try:
            return float(s)
        except ValueError:
            pass
    return s


# ── 流式集合解析 ────────────────────────────────────────────

def _find_flow_end(text: str, start: int, open_ch: str, close_ch: str) -> int:
    """找到流式集合的闭合括号位置，处理嵌套和引号。"""
    depth = 0
    i = start
    in_quote: str | None = None
    while i < len(text):
        ch = text[i]
        if in_quote:
            if ch == "\\" and in_quote == '"':
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
        else:
            if ch in ('"', "'"):
                in_quote = ch
            elif ch == open_ch:
                depth += 1
            elif ch == close_ch:
                depth -= 1
                if depth == 0:
                    return i
        i += 1
    raise YAMLDecodeError(f"未闭合的流式集合 '{open_ch}': {text[:60]!r}")


def _split_flow_items(text: str) -> list[str]:
    """按顶层逗号拆分流式集合元素（跳过嵌套和引号内的逗号）。"""
    items: list[str] = []
    depth_brace = depth_bracket = 0
    in_quote: str | None = None
    current: list[str] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if in_quote:
            if ch == "\\" and in_quote == '"':
                current.append(text[i : i + 2])
                i += 2
                continue
            current.append(ch)
            if ch == in_quote:
                in_quote = None
        else:
            if ch in ('"', "'"):
                in_quote = ch
                current.append(ch)
            elif ch == "{":
                depth_brace += 1
                current.append(ch)
            elif ch == "}":
                depth_brace -= 1
                current.append(ch)
            elif ch == "[":
                depth_bracket += 1
                current.append(ch)
            elif ch == "]":
                depth_bracket -= 1
                current.append(ch)
            elif ch == "," and depth_brace == depth_bracket == 0:
                items.append("".join(current).strip())
                current = []
            else:
                current.append(ch)
        i += 1
    tail = "".join(current).strip()
    if tail:
        items.append(tail)
    return items


def _flow_depth(text: str) -> int:
    """返回文本中尚未闭合的流式括号数（引号感知，`{`/`}`/`[`/`]` 按栈配对）。"""
    stack: list[str] = []
    in_quote: str | None = None
    i = 0
    while i < len(text):
        ch = text[i]
        if in_quote:
            if ch == "\\" and in_quote == '"':
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
        elif ch in ('"', "'"):
            in_quote = ch
        elif ch in "{[":
            stack.append(ch)
        elif ch in "}]" and stack:
            stack.pop()
        i += 1
    return len(stack)


_DOUBLE_QUOTE_ESCAPES = {
    '"': '"',
    "\\": "\\",
    "/": "/",
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "b": "\b",
    "f": "\f",
    "0": "\0",
}


def _unquote_text(s: str) -> str:
    """去掉成对的引号并处理转义；非引号文本原样返回。"""
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ('"', "'"):
        inner = s[1:-1]
        if s[0] == "'":
            return inner.replace("''", "'")
        out: list[str] = []
        i = 0
        n = len(inner)
        while i < n:
            ch = inner[i]
            if ch == "\\" and i + 1 < n:
                nxt = inner[i + 1]
                if nxt in _DOUBLE_QUOTE_ESCAPES:
                    out.append(_DOUBLE_QUOTE_ESCAPES[nxt])
                    i += 2
                    continue
                if nxt == "u" and i + 6 <= n:
                    hex_part = inner[i + 2 : i + 6]
                    try:
                        code = int(hex_part, 16)
                        if (
                            0xD800 <= code <= 0xDBFF
                            and i + 12 <= n
                            and inner[i + 6 : i + 8] == "\\u"
                        ):
                            low = int(inner[i + 8 : i + 12], 16)
                            if 0xDC00 <= low <= 0xDFFF:
                                out.append(
                                    chr(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00))
                                )
                                i += 12
                                continue
                        out.append(chr(code))
                        i += 6
                        continue
                    except ValueError:
                        pass
                if nxt == "U" and i + 10 <= n:
                    hex_part = inner[i + 2 : i + 10]
                    try:
                        out.append(chr(int(hex_part, 16)))
                        i += 10
                        continue
                    except ValueError:
                        pass
                if nxt == "x" and i + 4 <= n:
                    hex_part = inner[i + 2 : i + 4]
                    try:
                        out.append(chr(int(hex_part, 16)))
                        i += 4
                        continue
                    except ValueError:
                        pass
            out.append(ch)
            i += 1
        return "".join(out)
    return s


def _flow_key_colon(item: str) -> int:
    """流映射条目里键值分隔冒号的位置（引号感知）；无分隔符返回 -1。

    引号键：闭合引号后的第一个 `:` 即分隔符（`{"a":1}` 合法）。
    裸键：`:` 后必须是空白、`,`、`}`、`]` 或行尾（`{a:1}` 整体是标量键 `a:1`，
    与 PyYAML 一致）。
    """
    n = len(item)
    i = 0
    while i < n and item[i] in " \t":
        i += 1
    if i < n and item[i] in ('"', "'"):
        quote = item[i]
        i += 1
        while i < n:
            ch = item[i]
            if quote == '"' and ch == "\\":
                i += 2
                continue
            i += 1
            if ch == quote:
                break
        while i < n and item[i] in " \t":
            i += 1
        return i if i < n and item[i] == ":" else -1
    in_quote: str | None = None
    while i < n:
        ch = item[i]
        if in_quote:
            if ch == "\\" and in_quote == '"':
                i += 1
            elif ch == in_quote:
                in_quote = None
        elif ch in ('"', "'"):
            in_quote = ch
        elif ch == ":" and (i + 1 >= n or item[i + 1] in " ,}]"):
            return i
        i += 1
    return -1


def _parse_flow_mapping(inner: str) -> dict[str, Any]:
    """解析流映射内部文本（外层括号已剥离，可跨行、可含注释与引号键）。"""
    result: dict[str, Any] = {}
    for item in _split_flow_items(inner):
        if not item:
            continue
        colon = _flow_key_colon(item)
        if colon < 0:
            result[_unquote_text(item)] = None
            continue
        result[_unquote_text(item[:colon].strip())] = _parse_flow(item[colon + 1 :])
    return result


def _parse_flow(text: str) -> Any:
    """解析流式集合（{...} 或 [...]）或标量；集合可跨行、可含注释。"""
    s = text.strip()
    if not s:
        return ""
    # 流映射
    if s.startswith("{"):
        end = _find_flow_end(s, 0, "{", "}")
        trailing = s[end + 1 :].strip()
        if trailing:
            raise YAMLDecodeError(f"流映射后存在多余内容: {trailing!r}")
        return _parse_flow_mapping(s[1:end])
    # 流序列
    if s.startswith("["):
        end = _find_flow_end(s, 0, "[", "]")
        trailing = s[end + 1 :].strip()
        if trailing:
            raise YAMLDecodeError(f"流序列后存在多余内容: {trailing!r}")
        return [_parse_flow(item) for item in _split_flow_items(s[1:end])]
    # 引号字符串
    if (s.startswith('"') and s.endswith('"')) or (
        s.startswith("'") and s.endswith("'")
    ):
        return _unquote_text(s)
    if _UNSUPPORTED_PREFIX_RE.match(s):
        raise YAMLDecodeError(f"不支持的 YAML 语法（锚点/别名/标签）: {s!r}")
    # 去掉行内注释（不在引号内的 #）
    hash_idx = _find_comment_start(s)
    if hash_idx > 0:
        s = s[:hash_idx].rstrip()
    return _parse_scalar(s)


def _find_comment_start(s: str) -> int:
    """找到不在引号内的 # 位置（# 须处于行首或前面为空白字符）。"""
    in_quote: str | None = None
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        if in_quote:
            if ch == "\\" and in_quote == '"':
                i += 2
                continue
            if ch == "'" and in_quote == "'" and i + 1 < n and s[i + 1] == "'":
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
        else:
            if ch in ('"', "'"):
                in_quote = ch
            elif ch == "#" and (i == 0 or s[i - 1] in " \t"):
                return i
        i += 1
    return -1


# ── 块解析核心 ──────────────────────────────────────────────

def _line_indent(line: str) -> int:
    """返回行的缩进空格数。"""
    return len(line) - len(line.lstrip(" "))


def _strip_comment(line: str) -> str:
    """去掉行尾注释（保留引号内的 #）。"""
    idx = _find_comment_start(line)
    if idx >= 0:
        return line[:idx].rstrip()
    return line.rstrip()


_BLOCK_SCALAR_HEADER_RE = re.compile(r"^[|>](?:[+-]?\d*|\d*[+-]?)$")


class _BlockParser:
    """递归下降的 YAML 块解析器。"""

    def __init__(self, text: str) -> None:
        normalized = text.replace("\r\n", "\n")
        if normalized.endswith("\n"):
            normalized = normalized[:-1]
        self.lines: list[str] = normalized.split("\n")
        self.pos = 0

    def parse(self) -> Any:
        self._skip_empty()
        if self.pos >= len(self.lines):
            return None
        # 允许单文档开头的 `---` 标记（与 PyYAML safe_load 一致）；多文档后续再遇 `---` 显式报错。
        first = self.lines[self.pos]
        if _line_indent(first) == 0:
            first_stripped = _strip_comment(first)
            if first_stripped == "---":
                self.pos += 1
                self._skip_empty()
                if self.pos >= len(self.lines):
                    return None
            elif first_stripped.startswith("--- "):
                self.lines[self.pos] = first_stripped[4:].lstrip()
            elif first_stripped == "...":
                return None
        result = self._parse_node(0)
        self._skip_empty()
        if self.pos < len(self.lines):
            tail_line = self.lines[self.pos]
            if _line_indent(tail_line) == 0 and _strip_comment(tail_line) == "...":
                self.pos += 1
                self._skip_empty()
        if self.pos < len(self.lines):
            bad = self.lines[self.pos]
            raise YAMLDecodeError(
                f"第 {self.pos + 1} 行: 解析后仍有未消费内容（多文档或语法错误）: {bad!r}"
            )
        return result

    def _skip_empty(self) -> None:
        while self.pos < len(self.lines):
            stripped = self.lines[self.pos].strip()
            if stripped and not stripped.startswith("#"):
                break
            self.pos += 1

    def _parse_node(self, min_indent: int) -> Any:
        if self.pos >= len(self.lines):
            return None
        line = self.lines[self.pos]
        indent = _line_indent(line)
        stripped = _strip_comment(line[indent:])

        # 流式集合（行首 { 或 [，可跨行）
        if stripped.startswith(("{", "[")):
            self.pos += 1
            return _parse_flow(self._collect_flow_value(stripped))

        # 多行文字块 | 或 >
        if _BLOCK_SCALAR_HEADER_RE.match(stripped):
            return self._parse_block_scalar(indent)

        # 块序列
        if stripped.startswith("- ") or stripped == "-":
            return self._parse_sequence(indent)

        # 块映射
        if ":" in stripped:
            colon_pos = self._find_key_colon(stripped)
            if colon_pos >= 0:
                return self._parse_mapping(indent)

        # 单行标量（兜底）
        self.pos += 1
        return _parse_flow(stripped)

    def _find_key_colon(self, s: str) -> int:
        """找到键值分隔的 : 位置（后跟空格或行尾，不在引号内）。"""
        in_quote: str | None = None
        i = 0
        n = len(s)
        while i < n:
            ch = s[i]
            if in_quote:
                if ch == "\\" and in_quote == '"':
                    i += 2
                    continue
                if ch == "'" and in_quote == "'" and i + 1 < n and s[i + 1] == "'":
                    i += 2
                    continue
                if ch == in_quote:
                    in_quote = None
            else:
                if ch in ('"', "'"):
                    in_quote = ch
                elif ch == ":" and (i + 1 >= n or s[i + 1] == " "):
                    return i
            i += 1
        return -1

    def _parse_mapping(self, base_indent: int) -> dict[str, Any]:
        result: dict[str, Any] = {}
        while self.pos < len(self.lines):
            self._skip_empty()
            if self.pos >= len(self.lines):
                break
            line = self.lines[self.pos]
            indent = _line_indent(line)
            if indent < base_indent:
                break
            if indent > base_indent:
                raise YAMLDecodeError(
                    f"第 {self.pos + 1} 行: 映射内意外缩进 ({indent} > {base_indent}): {line!r}"
                )
            stripped = _strip_comment(line[indent:])
            if indent == 0 and stripped in ("---", "..."):
                break
            colon_pos = self._find_key_colon(stripped)
            if colon_pos < 0:
                raise YAMLDecodeError(
                    f"第 {self.pos + 1} 行: 映射行缺少键值分隔符 ':': {line!r}"
                )
            key = stripped[:colon_pos].strip()
            # 去掉键的引号并处理转义
            if (key.startswith('"') and key.endswith('"')) or (
                key.startswith("'") and key.endswith("'")
            ):
                key = _unquote_text(key)
            after_colon = stripped[colon_pos + 1 :].strip()
            self.pos += 1
            if after_colon:
                # 块标量指示符 | 或 >
                if _BLOCK_SCALAR_HEADER_RE.match(after_colon):
                    result[key] = self._parse_block_scalar(indent, indicator=after_colon)
                # 流式集合
                elif after_colon.startswith(("{", "[")):
                    value = self._collect_flow_value(after_colon)
                    result[key] = _parse_flow(value)
                else:
                    result[key] = _parse_flow(after_colon)
            else:
                # 值在下一行
                self._skip_empty()
                if self.pos >= len(self.lines):
                    result[key] = None
                    continue
                next_line = self.lines[self.pos]
                next_indent = _line_indent(next_line)
                if next_indent <= base_indent:
                    # 标准 YAML 允许块序列与父键同缩进：
                    #   models:
                    #   - item
                    if (
                        next_indent == base_indent
                        and _strip_comment(next_line[next_indent:]).startswith("- ")
                    ):
                        result[key] = self._parse_node(next_indent)
                        continue
                    result[key] = None
                    continue
                result[key] = self._parse_node(next_indent)
        return result

    def _collect_flow_value(self, start: str) -> str:
        """收集可能跨多行的流式集合值（当前行已消费）。

        续行去掉注释后拼接，直到括号按栈配对闭合；整体（含引号键）交给
        `_parse_flow` 解析。块式路径不经过这里。
        """
        text = _strip_comment(start)
        depth = _flow_depth(text)
        while depth > 0 and self.pos < len(self.lines):
            line = _strip_comment(self.lines[self.pos].strip())
            self.pos += 1
            if not line:
                continue
            text += " " + line
            depth = _flow_depth(text)
        if depth > 0:
            raise YAMLDecodeError(f"第 {self.pos} 行: 流式集合括号未闭合: {text[:60]!r}")
        return text

    def _parse_sequence(self, base_indent: int) -> list[Any]:
        result: list[Any] = []
        while self.pos < len(self.lines):
            self._skip_empty()
            if self.pos >= len(self.lines):
                break
            line = self.lines[self.pos]
            indent = _line_indent(line)
            if indent < base_indent:
                break
            if indent > base_indent:
                raise YAMLDecodeError(
                    f"第 {self.pos + 1} 行: 序列内意外缩进 ({indent} > {base_indent}): {line!r}"
                )
            stripped = _strip_comment(line[indent:])
            if not stripped.startswith("-"):
                break
            if stripped != "-" and not stripped.startswith("- "):
                raise YAMLDecodeError(
                    f"第 {self.pos + 1} 行: 序列标记 '-' 后缺少空格: {line!r}"
                )
            raw_after = line[indent + 1 :]
            after_dash = stripped[1:].strip()
            self.pos += 1
            if after_dash:
                # - key: value 形式 → 嵌套映射（按实际 key 列对齐，兼容 `-   k: v`）
                if ":" in after_dash and self._find_key_colon(after_dash) >= 0:
                    key_indent = indent + 1 + (len(raw_after) - len(raw_after.lstrip(" ")))
                    self.pos -= 1
                    fake_line = " " * key_indent + after_dash
                    self.lines[self.pos] = fake_line
                    result.append(self._parse_mapping(key_indent))
                elif _BLOCK_SCALAR_HEADER_RE.match(after_dash):
                    result.append(self._parse_block_scalar(indent, indicator=after_dash))
                elif after_dash.startswith(("{", "[")):
                    value = self._collect_flow_value(after_dash)
                    result.append(_parse_flow(value))
                else:
                    result.append(_parse_flow(after_dash))
            else:
                # 值在下一行
                self._skip_empty()
                if self.pos >= len(self.lines):
                    result.append(None)
                    continue
                next_line = self.lines[self.pos]
                next_indent = _line_indent(next_line)
                if next_indent <= base_indent:
                    result.append(None)
                    continue
                result.append(self._parse_node(next_indent))
        return result

    def _parse_block_scalar(self, base_indent: int, indicator: str | None = None) -> str:
        """解析 | 或 > 多行文字块。

        indicator: 如果由 _parse_mapping/_parse_sequence 调用，传入已解析的指示符（如 '|'、'|-'、'>-'）。
                   否则从当前行自动检测并推进 pos。
        """
        if indicator is None:
            line = self.lines[self.pos]
            indicator = _strip_comment(line[_line_indent(line):])
            self.pos += 1  # 从指示符行推进到内容行
        folded = indicator.startswith(">")
        chomp = ""
        if "-" in indicator[1:]:
            chomp = "-"
        elif "+" in indicator[1:]:
            chomp = "+"
        # 检测内容行的实际缩进
        content_indent: int | None = None
        content_lines: list[str] = []
        while self.pos < len(self.lines):
            line = self.lines[self.pos]
            if not line.strip():
                content_lines.append("")
                self.pos += 1
                continue
            indent = _line_indent(line)
            if indent <= base_indent:
                break
            if content_indent is None:
                content_indent = indent
            if indent >= content_indent:
                content_lines.append(line[content_indent:])
            else:
                break
            self.pos += 1
        # 统计并剥离尾部空行（+ chomping 需要保留）
        trailing_empty = 0
        while content_lines and not content_lines[-1].strip():
            content_lines.pop()
            trailing_empty += 1
        if not content_lines:
            return "\n" * trailing_empty if chomp == "+" else ""
        if folded:
            out_parts: list[str] = []
            buf: list[str] = []
            empty_run = 0
            for l in content_lines:
                if l.strip():
                    if empty_run > 0:
                        if buf:
                            out_parts.append(" ".join(buf))
                            buf = []
                        out_parts.append("\n" * empty_run)
                        empty_run = 0
                    buf.append(l.strip())
                else:
                    if buf:
                        out_parts.append(" ".join(buf))
                        buf = []
                    empty_run += 1
            if buf:
                out_parts.append(" ".join(buf))
            body = "".join(out_parts)
            if chomp == "+":
                return body + "\n" * (1 + trailing_empty)
            return body
        body = "\n".join(content_lines)
        if chomp == "-":
            return body
        if chomp == "+":
            return body + "\n" * (1 + trailing_empty)
        return body + "\n"


# ── 公共 API：safe_load ────────────────────────────────────

def safe_load(stream: Any) -> Any:
    """解析 YAML 字符串/字节串/文件对象为 Python 对象（兼容 PyYAML safe_load）。"""
    if stream is None:
        return None
    if hasattr(stream, "read"):
        stream = stream.read()
    if isinstance(stream, (bytes, bytearray)):
        text = bytes(stream).decode("utf-8")
    else:
        text = str(stream)
    if not text or not text.strip():
        return None
    parser = _BlockParser(text)
    return parser.parse()


# ── 公共 API：dump ─────────────────────────────────────────

def dump(
    data: Any,
    stream: TextIO | None = None,
    *,
    default_flow_style: bool = False,
    allow_unicode: bool = True,
    sort_keys: bool = True,
) -> str:
    """将 Python 对象序列化为 YAML 字符串并写入 stream（如有）。

    参数签名兼容 pyyaml.dump()，仅使用本项目需要的子集。
    """
    text = _dump_node(data, indent=0, sort_keys=sort_keys, allow_unicode=allow_unicode)
    if stream is not None:
        stream.write(text)
    return text


def _dump_node(
    data: Any, indent: int, *, sort_keys: bool, allow_unicode: bool
) -> str:
    prefix = "  " * indent
    if data is None:
        return prefix + "null\n"
    if isinstance(data, bool):
        return prefix + ("true" if data else "false") + "\n"
    if isinstance(data, int):
        return prefix + str(data) + "\n"
    if isinstance(data, float):
        if math.isinf(data):
            return prefix + (".inf" if data > 0 else "-.inf") + "\n"
        if math.isnan(data):
            return prefix + ".nan\n"
        return prefix + repr(data) + "\n"
    if isinstance(data, str):
        if "\n" in data:
            chomp = "" if data.endswith("\n") else "-"
            lines = data[:-1].split("\n") if data.endswith("\n") else data.split("\n")
            result = prefix + f"|{chomp}\n"
            for l in lines:
                result += prefix + "  " + l + "\n"
            return result
        return prefix + _quote_if_needed(data, allow_unicode) + "\n"
    if isinstance(data, list):
        if not data:
            return prefix + "[]\n"
        parts: list[str] = []
        for item in data:
            if isinstance(item, (dict, list)):
                parts.append(prefix + "-\n")
                parts.append(_dump_node(item, indent + 1, sort_keys=sort_keys, allow_unicode=allow_unicode))
            else:
                val = _dump_node(item, 0, sort_keys=sort_keys, allow_unicode=allow_unicode).lstrip()
                parts.append(prefix + "- " + val)
        return "".join(parts)
    if isinstance(data, dict):
        if not data:
            return prefix + "{}\n"
        keys = sorted(data.keys()) if sort_keys else list(data.keys())
        parts: list[str] = []
        for k in keys:
            v = data[k]
            key_str = _quote_if_needed(str(k), allow_unicode)
            if isinstance(v, (dict, list)) and v:
                parts.append(prefix + key_str + ":\n")
                parts.append(_dump_node(v, indent + 1, sort_keys=sort_keys, allow_unicode=allow_unicode))
            else:
                val = _dump_node(v, 0, sort_keys=sort_keys, allow_unicode=allow_unicode).lstrip()
                parts.append(prefix + key_str + ": " + val)
        return "".join(parts)
    return prefix + str(data) + "\n"


def _quote_if_needed(s: str, allow_unicode: bool) -> str:
    """按需给字符串加引号。"""
    if not s:
        return '""'
    ensure_ascii = not allow_unicode
    # YAML 特殊值（bool / null / 数字 / .inf / .nan）需要引号
    sl = s.lower()
    if sl in _BOOL_MAP or sl in _NULL_SET or sl in (".inf", "+.inf", "-.inf", ".nan"):
        return json.dumps(s, ensure_ascii=ensure_ascii)
    if _FLOAT_RE.match(s) or re.match(r"^[-+]?\d+$", s):
        return json.dumps(s, ensure_ascii=ensure_ascii)
    if not allow_unicode and not s.isascii():
        return json.dumps(s, ensure_ascii=True)
    # 行首特殊字符（流指示器）
    if s[0] in "-?,:[]{}#&*!|>%@`":
        return json.dumps(s, ensure_ascii=ensure_ascii)
    # 含会触发歧义的字符组合
    needs_quote = False
    if ": " in s or s.endswith(":"):
        needs_quote = True
    elif " #" in s or s.startswith("#"):
        needs_quote = True
    elif any(ch in s for ch in "{}[]&*?|>!%@`'\"\\~") or any(ord(ch) < 0x20 for ch in s):
        needs_quote = True
    if needs_quote or s.startswith(" ") or s.endswith(" "):
        return json.dumps(s, ensure_ascii=ensure_ascii)
    return s


# ── pyyaml 兼容别名 ────────────────────────────────────────

def safe_dump(data: Any, stream: TextIO | None = None, **kwargs: Any) -> str:
    """safe_load 的对称序列化，等同于 dump。"""
    return dump(data, stream, **kwargs)
