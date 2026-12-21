"""纯 Python 的 TOML 子集解析器 — 提供 loads / load / TOMLDecodeError。

背景（2026-11-23 用户裁定）：脚本要「版本无关、尽可能原生 stdlib」。仓库原先多处
``import tomllib``（Python 3.11 才进标准库），把硬门槛抬到 3.11，老机器/系统
python3（3.9）直接跑不起来；仓库又不引第三方 TOML 依赖（tomli）。本模块用纯 stdlib
实现仓库实际用到的子集，调用方写::

    from scripts.libs import toml_compat as tomllib
    data = tomllib.loads(text)          # 或 tomllib.load(open(path, "rb"))

即可保持 ``tomllib.load / loads / TOMLDecodeError`` 的形状，最低解释器降到 3.9。

**选择纯实现优先**，不在有 tomllib/tomli 时切换到真库：同一份输入在两个解释器上必须
得到同一结果（3.9 与 3.14 行为漂移会让「换个 python3 跑」变成隐形的语义变化）。等价性
由 tests/test_toml_compat.py 在有 tomllib 的解释器上逐文件比对钉住。

支持（TOML v1.0.0 的常用部分）：
  - 表 ``[a.b]``、引号段 ``[a."b.c"]``、点号键 ``a.b.c = 1``
  - 数组表 ``[[x]]``（含在数组表元素下继续开 ``[x.y]``）
  - 键值：bare/quoted 键、点号键、行内表 ``{k = v}``
  - 数组：可跨行、可异构、尾随逗号、内部注释
  - 字符串：basic/literal 单行与多行（多行含行尾反斜杠续行、``\\uXXXX``/``\\UXXXXXXXX`` 转义）
  - 整数（十/十六/八/二进制，下划线分隔）、浮点（含 inf/nan）、布尔
  - 日期时间（offset datetime / local datetime / local date / local time）
    只做语法与字段范围校验，**按原文字符串返回**（仓库只需要字符串口径；
    tomllib 会转 datetime 对象，这是与本模块唯一的类型差异）

不支持（遇到即抛 TOMLDecodeError，绝不静默跳过）：
  - 行内表跨行、行内表尾随逗号（TOML 1.0 同样禁止）
  - 重复键 / 重复定义表 / 点号键与表头互相重定义 / 行内表被外部扩展
  - 未闭合的字符串、数组、行内表、表头；无效转义；未转义控制字符
  - 日历级日期校验（如 2021-02-30）：只校验字段范围，不查闰年/月天数
"""

from __future__ import annotations

import re
from datetime import date as _date_cls
from typing import IO, Any, NoReturn

__all__ = ["TOMLDecodeError", "load", "loads"]

# ── 词法常量 ────────────────────────────────────────────────

_BARE_KEY_RE = re.compile(r"[A-Za-z0-9_-]+")

_INT_DEC_RE = re.compile(r"[+-]?(?:0|[1-9](?:_?[0-9])*)")
_INT_HEX_RE = re.compile(r"0x[0-9A-Fa-f](?:_?[0-9A-Fa-f])*")
_INT_OCT_RE = re.compile(r"0o[0-7](?:_?[0-7])*")
_INT_BIN_RE = re.compile(r"0b[01](?:_?[01])*")
_FLOAT_RE = re.compile(
    r"[+-]?(?:0|[1-9](?:_?[0-9])*)"
    r"(?:\.(?:[0-9](?:_?[0-9])*))?"
    r"(?:[eE][+-]?[0-9](?:_?[0-9])*)?"
)

_TIME_PART = r"(?P<time>[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?)"
_DATE_PART = r"(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})"
_DATE_RE = re.compile(_DATE_PART)
_DATETIME_RE = re.compile(
    _DATE_PART + r"[Tt ]" + _TIME_PART + r"(?P<offset>[Zz]|[+-][0-9]{2}:[0-9]{2})?"
)
_TIME_RE = re.compile(_TIME_PART)

_VALUE_TERMINATORS = frozenset(" \t\n\r,]}#")

_SIMPLE_ESCAPES = {
    "b": "\b",
    "t": "\t",
    "n": "\n",
    "f": "\f",
    "r": "\r",
    '"': '"',
    "\\": "\\",
}


class TOMLDecodeError(ValueError):
    """TOML 语法错误。消息带 ``(at line L, column C)``，与 stdlib tomllib 同形。"""

    def __init__(
        self, msg: str, doc: str | None = None, pos: int | None = None
    ) -> None:
        if doc is not None and pos is not None:
            line = doc.count("\n", 0, pos) + 1
            column = pos - doc.rfind("\n", 0, pos)
            msg = f"{msg} (at line {line}, column {column})"
        super().__init__(msg)


def _is_control(ch: str) -> bool:
    code = ord(ch)
    return (code < 0x20 and code != 0x09) or code == 0x7F


def _check_date(text: str) -> None:
    """日历级校验（含闰年/月天数），与 stdlib tomllib 口径一致。"""
    year, month, day = int(text[0:4]), int(text[5:7]), int(text[8:10])
    try:
        _date_cls(year, month, day)  # noqa: B018 - 只用其校验副作用
    except ValueError:
        raise TOMLDecodeError(f"日期无效: {text}") from None


def _check_time(text: str) -> None:
    hour, minute, second = int(text[0:2]), int(text[3:5]), int(text[6:8])
    if hour > 23 or minute > 59 or second > 59:
        raise TOMLDecodeError(f"时间字段越界: {text}")


def _check_offset(text: str) -> None:
    off_hour, off_minute = int(text[1:3]), int(text[4:6])
    if off_hour > 23 or off_minute > 59:
        raise TOMLDecodeError(f"时区偏移越界: {text}")


class _Parser:
    def __init__(self, text: str) -> None:
        self.s = text
        self.n = len(text)
        self.i = 0
        self.root: dict[str, Any] = {}
        self.current: dict[str, Any] = self.root
        # 语义标记（用 dict/list 的 id 记账，对象始终被文档树引用，id 不会被复用）
        self._explicit: set[int] = set()    # 表头显式定义过的表
        self._dotted: set[int] = set()      # 点号键创建的表
        self._inline: set[int] = set()      # 行内表（自包含，外部不可扩展）
        self._array_headers: set[int] = set()  # [[x]] 创建的数组

    # ── 错误与空白 ──

    def _error(self, msg: str, pos: int | None = None) -> NoReturn:
        raise TOMLDecodeError(msg, self.s, self.i if pos is None else pos)

    def _at_newline(self, pos: int) -> int:
        """pos 处若是换行，返回换行宽度（1 或 2），否则 0。"""
        if pos < self.n:
            if self.s[pos] == "\n":
                return 1
            if self.s[pos] == "\r" and pos + 1 < self.n and self.s[pos + 1] == "\n":
                return 2
        return 0

    def _skip_ws(self) -> None:
        while self.i < self.n and self.s[self.i] in " \t":
            self.i += 1

    def _skip_comment(self) -> None:
        while self.i < self.n and self.s[self.i] != "\n":
            if self.s[self.i] == "\r" and self.s.startswith("\r\n", self.i):
                return
            self.i += 1

    def _skip_blank(self) -> None:
        """跳过空白、换行与整行注释（语句之间允许任意出现）。"""
        while self.i < self.n:
            ch = self.s[self.i]
            if ch in " \t":
                self.i += 1
            elif ch == "#":
                self._skip_comment()
            else:
                width = self._at_newline(self.i)
                if width:
                    self.i += width
                elif ch == "\r":
                    self._error("裸回车符 \\r 不是合法换行（应为 \\r\\n）")
                else:
                    return

    def _skip_ws_comments_newlines(self) -> None:
        """数组内部允许换行与注释。"""
        while self.i < self.n:
            ch = self.s[self.i]
            if ch in " \t":
                self.i += 1
            elif ch == "#":
                self._skip_comment()
            else:
                width = self._at_newline(self.i)
                if width:
                    self.i += width
                elif ch == "\r":
                    self._error("裸回车符 \\r 不是合法换行（应为 \\r\\n）")
                else:
                    return

    def _finish_line(self) -> None:
        self._skip_ws()
        if self.i < self.n and self.s[self.i] == "#":
            self._skip_comment()
        if self.i >= self.n:
            return
        width = self._at_newline(self.i)
        if width:
            self.i += width
            return
        if self.s[self.i] == "\r":
            self._error("裸回车符 \\r 不是合法换行（应为 \\r\\n）")
        self._error(f"行尾出现多余字符 {self.s[self.i]!r}")

    # ── 顶层 ──

    def parse(self) -> dict[str, Any]:
        while True:
            self._skip_blank()
            if self.i >= self.n:
                return self.root
            if self.s[self.i] == "[":
                self.current = self._parse_header()
            else:
                self._parse_keyval(self.current)
            self._finish_line()

    def _parse_header(self) -> dict[str, Any]:
        self.i += 1  # '['
        if self.i < self.n and self.s[self.i] == "[":
            self.i += 1
            self._skip_ws()
            keys = self._parse_key_path()
            self._skip_ws()
            if not self.s.startswith("]]", self.i):
                self._error("数组表头未闭合（缺少 ]]）")
            self.i += 2
            return self._declare_array_table(keys)
        self._skip_ws()
        keys = self._parse_key_path()
        self._skip_ws()
        if self.i >= self.n or self.s[self.i] != "]":
            self._error("表头未闭合（缺少 ]）")
        self.i += 1
        return self._declare_table(keys)

    def _declare_table(self, keys: list[str]) -> dict[str, Any]:
        parent = self._descend(keys[:-1])
        name = keys[-1]
        if name not in parent:
            table: dict[str, Any] = {}
            parent[name] = table
            self._explicit.add(id(table))
            return table
        value = parent[name]
        if not isinstance(value, dict):
            self._error(f"键 {name!r} 已有非表值，不能再定义为表")
        if id(value) in self._explicit:
            self._error(f"表 [{'.'.join(keys)}] 重复定义")
        if id(value) in self._dotted:
            self._error(f"表 [{'.'.join(keys)}] 已由点号键定义，不能再用表头重定义")
        if id(value) in self._inline:
            self._error(f"表 [{'.'.join(keys)}] 是行内表，不能再用表头重定义")
        self._explicit.add(id(value))
        return value

    def _declare_array_table(self, keys: list[str]) -> dict[str, Any]:
        parent = self._descend(keys[:-1])
        name = keys[-1]
        if name not in parent:
            array: list[Any] = []
            parent[name] = array
            self._array_headers.add(id(array))
        else:
            array = parent[name]
            if not isinstance(array, list) or id(array) not in self._array_headers:
                self._error(
                    f"[[{'.'.join(keys)}]] 类型冲突：该键已是静态数组或非数组值"
                )
        table: dict[str, Any] = {}
        array.append(table)
        self._explicit.add(id(table))
        return table

    def _descend(self, segments: list[str]) -> dict[str, Any]:
        """沿表头路径下钻，缺失的中间表隐式创建。"""
        cur = self.root
        for seg in segments:
            if seg not in cur:
                nxt: dict[str, Any] = {}
                cur[seg] = nxt
                cur = nxt
                continue
            value = cur[seg]
            if isinstance(value, dict):
                if id(value) in self._inline:
                    self._error(f"键 {seg!r} 是行内表，不能在其下定义子表")
                cur = value
            elif (
                isinstance(value, list)
                and id(value) in self._array_headers
                and value
                and isinstance(value[-1], dict)
            ):
                cur = value[-1]
            else:
                self._error(f"键 {seg!r} 不是表，无法在其下定义子表")
        return cur

    # ── 键值 ──

    def _parse_key_path(self) -> list[str]:
        keys = [self._parse_key()]
        while True:
            save = self.i
            self._skip_ws()
            if self.i < self.n and self.s[self.i] == ".":
                self.i += 1
                self._skip_ws()
                keys.append(self._parse_key())
            else:
                self.i = save
                return keys

    def _parse_key(self) -> str:
        if self.i >= self.n:
            self._error("缺少键名")
        ch = self.s[self.i]
        if ch == '"':
            return self._parse_basic_string(multiline_ok=False)
        if ch == "'":
            return self._parse_literal_string(multiline_ok=False)
        match = _BARE_KEY_RE.match(self.s, self.i)
        if not match:
            self._error(f"非法键名起始字符 {ch!r}")
        self.i = match.end()
        return match.group(0)

    def _parse_keyval(self, table: dict[str, Any]) -> None:
        keys = self._parse_key_path()
        self._skip_ws()
        if self.i >= self.n or self.s[self.i] != "=":
            self._error("键值对缺少 =")
        self.i += 1
        self._skip_ws()
        value = self._parse_value()
        self._assign(table, keys, value)

    def _assign(self, table: dict[str, Any], keys: list[str], value: Any) -> None:
        cur = table
        for seg in keys[:-1]:
            if seg not in cur:
                nxt: dict[str, Any] = {}
                cur[seg] = nxt
                self._dotted.add(id(nxt))
                cur = nxt
                continue
            existing = cur[seg]
            if not isinstance(existing, dict):
                self._error(f"键 {seg!r} 不是表，不能在其下写点号键")
            if id(existing) in self._explicit:
                self._error(f"表 {seg!r} 已用表头定义，不能再用点号键扩展")
            if id(existing) in self._inline:
                self._error(f"键 {seg!r} 是行内表，不能在其下扩展")
            cur = existing
        last = keys[-1]
        if last in cur:
            self._error(f"键 {'.'.join(keys)} 重复定义")
        cur[last] = value

    # ── 值 ──

    def _parse_value(self) -> Any:
        if self.i >= self.n:
            self._error("缺少值")
        ch = self.s[self.i]
        if ch == '"':
            return self._parse_basic_string(multiline_ok=True)
        if ch == "'":
            return self._parse_literal_string(multiline_ok=True)
        if ch == "[":
            return self._parse_array()
        if ch == "{":
            return self._parse_inline_table()
        return self._parse_scalar()

    def _parse_scalar(self) -> Any:
        start = self.i
        date_like = self._try_datetime()
        if date_like is not None:
            return date_like

        end = self.i
        while end < self.n and self.s[end] not in _VALUE_TERMINATORS:
            end += 1
        token = self.s[self.i : end]
        if not token:
            self._error("缺少值")
        self.i = end
        if token == "true":
            return True
        if token == "false":
            return False
        value = self._coerce_number(token)
        if value is not None:
            return value
        self._error(f"无效值 {token!r}", start)

    def _try_datetime(self) -> str | None:
        for pattern, kind in (
            (_DATETIME_RE, "datetime"),
            (_DATE_RE, "date"),
            (_TIME_RE, "time"),
        ):
            match = pattern.match(self.s, self.i)
            if not match:
                continue
            end = match.end()
            if end < self.n and self.s[end] not in _VALUE_TERMINATORS:
                continue
            text = match.group(0)
            if kind == "datetime":
                _check_date(match.group("date"))
                _check_time(match.group("time"))
                offset = match.group("offset")
                if offset and offset not in ("Z", "z"):
                    _check_offset(offset)
            elif kind == "date":
                _check_date(text)
            else:
                _check_time(text)
            self.i = end
            return text
        return None

    def _coerce_number(self, token: str) -> Any:
        if _INT_HEX_RE.fullmatch(token):
            return int(token[2:].replace("_", ""), 16)
        if _INT_OCT_RE.fullmatch(token):
            return int(token[2:].replace("_", ""), 8)
        if _INT_BIN_RE.fullmatch(token):
            return int(token[2:].replace("_", ""), 2)
        if _INT_DEC_RE.fullmatch(token):
            return int(token.replace("_", ""))
        if token in ("inf", "+inf"):
            return float("inf")
        if token == "-inf":
            return float("-inf")
        if token in ("nan", "+nan", "-nan"):
            return float("nan")
        if _FLOAT_RE.fullmatch(token) and any(c in token for c in ".eE"):
            return float(token.replace("_", ""))
        return None

    def _parse_array(self) -> list[Any]:
        self.i += 1  # '['
        items: list[Any] = []
        while True:
            self._skip_ws_comments_newlines()
            if self.i >= self.n:
                self._error("数组未闭合（缺少 ]）")
            if self.s[self.i] == "]":
                self.i += 1
                return items
            items.append(self._parse_value())
            self._skip_ws_comments_newlines()
            if self.i < self.n and self.s[self.i] == ",":
                self.i += 1
                continue
            if self.i < self.n and self.s[self.i] == "]":
                self.i += 1
                return items
            self._error("数组元素之间缺少 , 或 ]")

    def _parse_inline_table(self) -> dict[str, Any]:
        self.i += 1  # '{'
        table: dict[str, Any] = {}
        self._inline.add(id(table))
        self._skip_ws()
        if self.i < self.n and self.s[self.i] == "}":
            self.i += 1
            return table
        while True:
            if self.i >= self.n:
                self._error("行内表未闭合（缺少 }）")
            if self._at_newline(self.i) or self.s[self.i] == "\r":
                self._error("行内表不能跨行")
            keys = self._parse_key_path()
            self._skip_ws()
            if self.i >= self.n or self.s[self.i] != "=":
                self._error("行内表键值对缺少 =")
            self.i += 1
            self._skip_ws()
            value = self._parse_value()
            self._assign_inline(table, keys, value)
            self._skip_ws()
            if self.i < self.n and self.s[self.i] == ",":
                self.i += 1
                self._skip_ws()
                if self.i < self.n and self.s[self.i] == "}":
                    self._error("行内表不允许尾随逗号")
                continue
            if self.i < self.n and self.s[self.i] == "}":
                self.i += 1
                return table
            self._error("行内表键值对之间缺少 , 或 }")

    def _assign_inline(
        self, table: dict[str, Any], keys: list[str], value: Any
    ) -> None:
        cur = table
        for seg in keys[:-1]:
            if seg not in cur:
                nxt: dict[str, Any] = {}
                cur[seg] = nxt
                self._dotted.add(id(nxt))
                cur = nxt
                continue
            existing = cur[seg]
            if not isinstance(existing, dict):
                self._error(f"行内表里键 {seg!r} 不是表，不能在其下写点号键")
            if id(existing) in self._inline and id(existing) != id(table):
                self._error(f"行内表里键 {seg!r} 是行内表，不能在其下扩展")
            cur = existing
        last = keys[-1]
        if last in cur:
            self._error(f"键 {'.'.join(keys)} 重复定义")
        cur[last] = value

    # ── 字符串 ──

    def _parse_basic_string(self, multiline_ok: bool) -> str:
        if self.s.startswith('"""', self.i):
            if not multiline_ok:
                self._error("多行字符串不能用作键名")
            return self._parse_multiline_basic()
        self.i += 1  # '"'
        out: list[str] = []
        while True:
            if self.i >= self.n:
                self._error('字符串未闭合（缺少 "）')
            ch = self.s[self.i]
            if ch == '"':
                self.i += 1
                return "".join(out)
            if ch == "\\":
                out.append(self._parse_escape())
                continue
            if self._at_newline(self.i) or ch == "\r":
                self._error("单行字符串内不能换行")
            if _is_control(ch):
                self._error(f"字符串里出现未转义的控制字符 U+{ord(ch):04X}")
            out.append(ch)
            self.i += 1

    def _parse_multiline_basic(self) -> str:
        self.i += 3  # '"""'
        width = self._at_newline(self.i)
        if width:
            self.i += width
        out: list[str] = []
        while True:
            if self.i >= self.n:
                self._error('多行字符串未闭合（缺少 """）')
            ch = self.s[self.i]
            if ch == '"':
                run = self._quote_run()
                if run >= 3:
                    extra = run - 3
                    if extra > 2:
                        self._error("多行字符串内最多允许两个连续引号")
                    out.append('"' * extra)
                    self.i += run
                    return "".join(out)
                out.append('"' * run)
                self.i += run
                continue
            if ch == "\\":
                if self._trim_line_ending_backslash():
                    continue
                out.append(self._parse_escape())
                continue
            if ch == "\r":
                if not self.s.startswith("\r\n", self.i):
                    self._error("裸回车符 \\r 不是合法换行（应为 \\r\\n）")
                out.append("\n")
                self.i += 2
                continue
            if ch == "\n":
                out.append("\n")
                self.i += 1
                continue
            if _is_control(ch):
                self._error(f"字符串里出现未转义的控制字符 U+{ord(ch):04X}")
            out.append(ch)
            self.i += 1

    def _quote_run(self) -> int:
        end = self.i
        while end < self.n and self.s[end] == '"':
            end += 1
        return end - self.i

    def _trim_line_ending_backslash(self) -> bool:
        """行尾反斜杠续行：\\ + 行尾空白 + 换行 → 连后续所有空白/换行一起删掉。"""
        pos = self.i + 1
        while pos < self.n and self.s[pos] in " \t":
            pos += 1
        width = self._at_newline(pos)
        if not width:
            return False
        pos += width
        while pos < self.n and self.s[pos] in " \t":
            pos += 1
        # 续行规则：反斜杠必须是该行最后一个非空白字符，后续行首空白全部裁掉
        while pos < self.n:
            width = self._at_newline(pos)
            if not width:
                break
            pos += width
            while pos < self.n and self.s[pos] in " \t":
                pos += 1
        self.i = pos
        return True

    def _parse_escape(self) -> str:
        self.i += 1  # '\\'
        if self.i >= self.n:
            self._error("转义符后缺少字符")
        ch = self.s[self.i]
        simple = _SIMPLE_ESCAPES.get(ch)
        if simple is not None:
            self.i += 1
            return simple
        if ch in ("u", "U"):
            width = 4 if ch == "u" else 8
            digits = self.s[self.i + 1 : self.i + 1 + width]
            if len(digits) != width or any(
                c not in "0123456789abcdefABCDEF" for c in digits
            ):
                self._error(f"\\{ch} 转义需要 {width} 位十六进制数字")
            code = int(digits, 16)
            if code > 0x10FFFF or 0xD800 <= code <= 0xDFFF:
                self._error(f"\\{ch} 转义的码点无效: U+{code:04X}")
            self.i += 1 + width
            return chr(code)
        self._error(f"无效转义 \\{ch}")

    def _parse_literal_string(self, multiline_ok: bool) -> str:
        if self.s.startswith("'''", self.i):
            if not multiline_ok:
                self._error("多行字符串不能用作键名")
            return self._parse_multiline_literal()
        self.i += 1  # "'"
        out: list[str] = []
        while True:
            if self.i >= self.n:
                self._error("字符串未闭合（缺少 '）")
            ch = self.s[self.i]
            if ch == "'":
                self.i += 1
                return "".join(out)
            if self._at_newline(self.i) or ch == "\r":
                self._error("单行字符串内不能换行")
            if _is_control(ch):
                self._error(f"字符串里出现未转义的控制字符 U+{ord(ch):04X}")
            out.append(ch)
            self.i += 1

    def _parse_multiline_literal(self) -> str:
        self.i += 3  # "'''"
        width = self._at_newline(self.i)
        if width:
            self.i += width
        out: list[str] = []
        while True:
            if self.i >= self.n:
                self._error("多行字符串未闭合（缺少 '''）")
            ch = self.s[self.i]
            if ch == "'":
                end = self.i
                while end < self.n and self.s[end] == "'":
                    end += 1
                run = end - self.i
                if run >= 3:
                    extra = run - 3
                    if extra > 2:
                        self._error("多行字符串内最多允许两个连续单引号")
                    out.append("'" * extra)
                    self.i = end
                    return "".join(out)
                out.append("'" * run)
                self.i = end
                continue
            if ch == "\r":
                if not self.s.startswith("\r\n", self.i):
                    self._error("裸回车符 \\r 不是合法换行（应为 \\r\\n）")
                out.append("\n")
                self.i += 2
                continue
            if ch == "\n":
                out.append("\n")
                self.i += 1
                continue
            if _is_control(ch):
                self._error(f"字符串里出现未转义的控制字符 U+{ord(ch):04X}")
            out.append(ch)
            self.i += 1


def loads(s: str) -> dict[str, Any]:
    """解析 TOML 文本为 dict（与 ``tomllib.loads`` 同形）。"""
    if isinstance(s, (bytes, bytearray)):
        raise TypeError("toml_compat.loads() 期望 str；读取文件请用 load(fp)")
    if not isinstance(s, str):
        raise TypeError(f"toml_compat.loads() 期望 str，得到 {type(s).__name__}")
    return _Parser(s).parse()


def load(fp: IO[Any]) -> dict[str, Any]:
    """从文件对象解析 TOML；接受二进制（UTF-8）与文本两种模式。"""
    data = fp.read()
    if isinstance(data, (bytes, bytearray)):
        data = bytes(data).decode("utf-8")
    return loads(data)