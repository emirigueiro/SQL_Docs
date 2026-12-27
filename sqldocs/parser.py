"""Parser for the SQL Docs framework.

The documentation of a query lives in a block comment at the top of the file.
The block is divided into sections by banners made of "━" characters:

    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    SUMMARY
    ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Inline comments (``-- STEP n:``, ``-- NT:``, ``-- LC:``) may also appear in the
body of the query and are reported together with their line numbers.
"""

import re
import unicodedata

BANNER = re.compile(r"^\s*━{3,}\s*$")
BULLET = re.compile(r"^\s*[•*\-]\s+(.*)$")
STEP_LINE = re.compile(r"^\s*\[?\s*(Step|Paso)\s*(\d+)\s*\]?\s*(?:->|[→:\-–—])?\s*(.*)$", re.IGNORECASE)
KEY_VALUE = re.compile(r"^\s*([A-Za-zÀ-ÿ ]{1,40}?)\s*:\s*(.*)$")
INLINE_COMMENT = re.compile(r"--\s*(STEP[^:]*|LC|NT)\s*:\s*(.+)", re.IGNORECASE)
CTE_START = re.compile(r"^[ \t]*(?:WITH[ \t]+)?(\w+)[ \t]+AS[ \t]*\(", re.IGNORECASE | re.MULTILINE)
SELECT_START = re.compile(r"^[ \t]*SELECT\b", re.IGNORECASE | re.MULTILINE)

SECTION_ALIASES = {
    "SUMMARY": "summary",
    "DEPENDECIES AND RELATED PROGRAMS": "related_programs",
    "DEPENDENCIES AND RELATED PROGRAMS": "related_programs",
    "RELATED PROGRAMS": "related_programs",
    "SOURCES": "sources",
    "PRODUCTS": "products",
    "HISTORICAL VERSIONS": "versions",
    "TRANSFORMATION ARCHITECTURE": "steps",
    "TECHNICAL NOTES": "technical_notes",
}

SUMMARY_FIELDS = {
    "name": "name",
    "nombre": "name",
    "created date": "created_date",
    "fecha de creacion": "created_date",
    "description": "description",
    "descripcion": "description",
    "references": "references",
    "referencias": "references",
}

TABLE_HEADERS = {"#": "index"}


def _key(text: str) -> str:
    """Lowercase, drop accents and collapse spaces: 'Descripción' -> 'descripcion'."""
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", text).strip().lower()


def _find_header(sql: str):
    """Return (content, end_index) of the first block comment that contains a banner."""
    for match in re.finditer(r"/\*(.*?)\*/", sql, re.DOTALL):
        if "━" in match.group(1):
            return match.group(1), match.end()
    return "", 0


def _split_sections(header: str) -> dict:
    """Group the lines of the header by section, using banner / title / banner."""
    lines = header.splitlines()
    sections = {}
    current = None
    i = 0
    while i < len(lines):
        is_banner = (
            i + 2 < len(lines)
            and BANNER.match(lines[i])
            and BANNER.match(lines[i + 2])
            and lines[i + 1].strip()
        )
        if is_banner:
            current = SECTION_ALIASES.get(lines[i + 1].strip().upper())
            i += 3
            continue
        if current:
            sections.setdefault(current, []).append(lines[i])
        i += 1
    return sections


def _parse_summary(lines) -> dict:
    """'Key: value' pairs; lines without a known key continue the previous value."""
    fields, current = {}, None
    for raw in lines:
        line = raw.strip()
        if not line:
            continue
        match = KEY_VALUE.match(line)
        field = SUMMARY_FIELDS.get(_key(match.group(1))) if match else None
        if field:
            current = field
            fields[field] = match.group(2).strip()
        elif current:
            fields[current] = f"{fields[current]} {line}".strip()
    return fields


def _parse_bullets(lines) -> list:
    """One item per bullet; indented or plain lines continue the previous item."""
    items = []
    for raw in lines:
        if not raw.strip():
            continue
        match = BULLET.match(raw)
        if match:
            items.append(match.group(1).strip())
        elif items:
            items[-1] = f"{items[-1]} {raw.strip()}"
    return items


def _parse_table(lines) -> list:
    """Parse a pipe-separated table. The first row is the header; separators are skipped."""
    headers, rows = None, []
    for raw in lines:
        line = raw.strip()
        if not line or "|" not in line or set(line) <= set("-+|: "):
            continue
        if headers is None:
            headers = [TABLE_HEADERS.get(_key(h), _key(h)) for h in line.split("|")]
            continue
        cells = [c.strip() for c in line.split("|", len(headers) - 1)]
        cells += [""] * (len(headers) - len(cells))
        if any(cells):
            rows.append(dict(zip(headers, cells)))
    return rows


def _parse_steps(lines) -> list:
    """'[Step n] → title' starts a step; its bullets are the details of the step."""
    steps = []
    for raw in lines:
        if not raw.strip():
            continue
        step = STEP_LINE.match(raw)
        if step:
            label = f"{step.group(1).title()} {step.group(2)}"
            steps.append({"step": label, "title": step.group(3).strip(), "details": []})
            continue
        if not steps:
            continue
        bullet = BULLET.match(raw)
        if bullet:
            steps[-1]["details"].append(bullet.group(1).strip())
        elif steps[-1]["details"]:
            steps[-1]["details"][-1] += " " + raw.strip()
        else:
            steps[-1]["title"] += " " + raw.strip()
    return steps


def _top_level_mask(text: str) -> list:
    """True for each character that is outside any parentheses."""
    depth, mask = 0, []
    for ch in text:
        mask.append(depth == 0)
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(depth - 1, 0)
    return mask


def _statement_starts(body: str) -> list:
    """(position, label) of every top-level CTE and SELECT of the query body, in order."""
    mask = _top_level_mask(body)
    found = [(m.start(), m.group(1), False) for m in CTE_START.finditer(body) if mask[m.start()]]
    found += [(m.start(), None, True) for m in SELECT_START.finditer(body) if mask[m.start()]]
    found.sort(key=lambda item: item[0])

    starts, select_no = [], 0
    for pos, name, is_select in found:
        if is_select:
            select_no += 1
            name = f"SELECT {select_no}"
        starts.append((pos, name))
    return starts


def _next_start(starts, pos):
    """Name of the first CTE or SELECT that begins at or after pos."""
    for start_pos, name in starts:
        if start_pos >= pos:
            return name
    return None


def _previous_start(starts, pos):
    """Name of the last CTE or SELECT that begins at or before pos."""
    name = None
    for start_pos, start_name in starts:
        if start_pos <= pos:
            name = start_name
        else:
            break
    return name


def _parse_inline_comments(sql: str, body_start: int) -> list:
    """
    Comments in the body of the query (after the header).

    - STEP comments document the CTE or SELECT that follows them.
    - NT / LC comments belong to the CTE or SELECT they appear in.
    """
    body = sql[body_start:].replace("--LC:", "-- LC:").replace("--NT:", "-- NT:")
    lines_before_body = sql[:body_start].count("\n")
    starts = _statement_starts(body)

    results = []
    for match in INLINE_COMMENT.finditer(body):
        raw_class = match.group(1).strip()
        upper = raw_class.upper()
        if upper.startswith("STEP"):
            cls = re.sub(r"\s+", " ", raw_class).title()
            obj = _next_start(starts, match.start())
        else:
            cls = {"LC": "Line Comment", "NT": "Note"}.get(upper, raw_class)
            obj = _previous_start(starts, match.start())
        results.append({
            "order": len(results) + 1,
            "class": cls,
            "object": obj,
            "comment": match.group(2).strip(),
            "line": lines_before_body + body[:match.start()].count("\n") + 1,
        })
    return results


def parse_sql_documentation(sql: str) -> dict:
    sql = sql.replace("\r\n", "\n")
    header, body_start = _find_header(sql)
    sections = _split_sections(header)
    return {
        "summary": _parse_summary(sections.get("summary", [])),
        "related_programs": _parse_bullets(sections.get("related_programs", [])),
        "sources": _parse_table(sections.get("sources", [])),
        "products": _parse_table(sections.get("products", [])),
        "versions": _parse_table(sections.get("versions", [])),
        "steps": _parse_steps(sections.get("steps", [])),
        "technical_notes": _parse_bullets(sections.get("technical_notes", [])),
        "inline_comments": _parse_inline_comments(sql, body_start),
    }
