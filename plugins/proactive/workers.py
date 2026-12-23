"""Stage 2 partitioned read-only research and evidence compilation."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from typing import Any, Mapping

from . import log
from . import snapshot as snapshot_module
from . import storage
from .schemas import WORKER1_OPPORTUNITIES_SCHEMA, WORKER2_PREPARED_SCHEMA


WORKER_TEMPERATURE = 0.1
DEFAULT_WORKER_TIMEOUT_SECONDS = 120.0
STRUCTURED_OUTPUT_MODES = ("auto", "json_schema", "json_object", "prompt")
DEFAULT_STRUCTURED_OUTPUT_MODE = "auto"
WORKER_STRUCTURED_INSTRUCTIONS = (
    "Analyze the supplied snapshot and return a single raw JSON object matching "
    "the output contract in the system prompt."
)
MAX_REPAIR_RAW_CHARS = 6000
SOURCE_RE = re.compile(r"\[source:(\d+)\]")
# ``${VAR}`` / ``${env:VAR}`` — the shape config.yaml leaves verbatim when the
# referenced variable is unset in the reading process.
_ENV_REF_RE = re.compile(r"\$\{([^}]*)\}")
_REASONING_BLOCK_RE = re.compile(
    r"<(?:think|thought|reasoning)\b[^>]*>.*?</(?:think|thought|reasoning)>",
    re.IGNORECASE | re.DOTALL,
)
_FENCED_BLOCK_RE = re.compile(r"```[^\n]*\n(.*?)```", re.DOTALL)
_UNCLOSED_FENCE_RE = re.compile(r"```(?:json|jsonc)?\s*(\{.*)", re.IGNORECASE | re.DOTALL)
_HOST_LLM: Any = None

PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"


def _load_prompt(name: str) -> str:
    """Load one static worker instruction file verbatim.

    Reading at import time makes a missing or empty prompt fail during plugin
    registration instead of silently degrading candidate quality at run time.
    """
    path = PROMPTS_DIR / f"{name}.md"
    try:
        text = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RuntimeError(f"proactive prompt file missing: {path}") from exc
    if not text:
        raise RuntimeError(f"proactive prompt file is empty: {path}")
    return text


WORKER1_INSTRUCTIONS = _load_prompt("worker1")
WORKER2_INSTRUCTIONS = _load_prompt("worker2")


class WorkerOutputError(ValueError):
    """Raised when a structured worker response cannot be safely normalized."""


class SourceRegistry:
    """Track run-wide source numbers while allowing newly tracked goals to append evidence."""

    def __init__(self, mapping: Mapping[int, Mapping[str, Any]] | None = None) -> None:
        self.mapping: dict[int, dict[str, Any]] = {
            int(number): dict(entry) for number, entry in (mapping or {}).items()
        }
        self._next = max(self.mapping, default=0) + 1

    def marker_for(
        self,
        *,
        kind: str,
        origin: str,
        text: str,
        timestamp: str | None,
        filename: str,
        metadata: Mapping[str, Any] | None = None,
    ) -> str:
        for number, entry in self.mapping.items():
            if (
                entry.get("kind") == kind
                and entry.get("origin") == origin
                and entry.get("file") == filename
            ):
                return f"[source:{number}]"
        number = self._next
        self._next += 1
        self.mapping[number] = {
            "source": number,
            "kind": kind,
            "origin": origin,
            "timestamp": timestamp,
            "file": filename,
            "text": text,
            "metadata": dict(metadata or {}),
        }
        return f"[source:{number}]"


def _read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        log.warning_event(
            log.logger("workers"),
            "snapshot.file_missing",
            exc,
            stage="stage2",
            reason="missing_snapshot_file",
        )
        return ""


def _parse_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip()
        if not text:
            return None
        text = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def set_host_llm(llm_client: Any) -> None:
    """Remember the host-owned LLM client supplied during plugin registration."""
    global _HOST_LLM
    _HOST_LLM = llm_client


def _resolve_llm(llm_client: Any) -> Any:
    if llm_client is not None:
        return llm_client
    if _HOST_LLM is not None:
        return _HOST_LLM
    # Only this branch builds a client outside the host's process — the standalone
    # Cron bridge — so it is the only place where a ``${VAR}`` key reference can be
    # left unexpanded because the child environment was stripped of the credential.
    _require_resolved_credentials()
    from agent.plugin_llm import PluginLlm

    return PluginLlm(plugin_id="proactive")


def _require_resolved_credentials() -> None:
    """Raise when the main-model key is still an unexpanded ``${VAR}`` reference.

    An unresolved reference is not a configuration hint: it is sent verbatim as the
    API key, so the provider rejects it and the failure surfaces as an unexplained
    authentication error several layers down. Naming the variable here keeps the
    cause legible. Every other outcome — no key field, a real key, an unreadable
    config — stays silent and lets the provider call report for itself.
    """
    try:
        from hermes_cli.config import load_config_readonly

        config = load_config_readonly() or {}
    except Exception:
        return
    model = config.get("model") if isinstance(config, Mapping) else None
    api_key = str((model or {}).get("api_key") or "") if isinstance(model, Mapping) else ""
    match = _ENV_REF_RE.search(api_key)
    if match is None:
        return
    inner = match.group(1).strip()
    name = inner[len("env:"):].strip() if inner.startswith("env:") else inner
    provider = str((model or {}).get("provider") or "") if isinstance(model, Mapping) else ""
    log.error(
        log.logger("workers"),
        "worker.auth_unresolved",
        stage="stage2",
        provider=provider,
        env_ref=name,
    )
    raise RuntimeError(
        f"main model credential is unresolved: config.yaml references ${{{name}}} "
        f"but that variable is unset in this process; Stage 2 cannot authenticate"
    )


def _extract_non_interference(preferences: str) -> str:
    lines = preferences.splitlines()
    start = None
    for index, line in enumerate(lines):
        if line.strip().startswith("## ") and "non-interference" in line.lower():
            start = index
            break
    if start is None:
        return preferences.strip()
    end = len(lines)
    for index in range(start + 1, len(lines)):
        if lines[index].strip().startswith("## "):
            end = index
            break
    return "\n".join(lines[start:end]).strip()


def normalize_structured_output_mode(value: Any) -> str:
    """Normalize worker structured-output strategy; unknown values fall back to ``auto``."""
    mode = str(value or "").strip().lower()
    return mode if mode in STRUCTURED_OUTPUT_MODES else DEFAULT_STRUCTURED_OUTPUT_MODE


def _worker1_input(snapshot_dir: Path, preferences_path: Path) -> str:
    conversation = _read_text(snapshot_dir / "conversation.md")
    tracking = _read_text(snapshot_dir / "tracking.md")
    scheduled = _read_text(snapshot_dir / "scheduled-crons.md")
    preferences = _read_text(preferences_path)
    rules = _extract_non_interference(preferences)
    return "\n\n".join(
        [
            "## conversation.md\n\n" + conversation.rstrip(),
            "## tracking.md\n\n" + tracking.rstrip(),
            "## scheduled-crons.md\n\n" + scheduled.rstrip(),
            "## Non-interference rules from preferences\n\n" + rules,
            "## Output format reminder\n\n"
            "Return a single raw JSON object only (no markdown fences or prose) using "
            'exact top-level keys "tracking_upserts" and "candidates".\n'
            'Empty result: {"tracking_upserts": [], "candidates": []}',
        ]
    )


def _worker2_input(snapshot_dir: Path) -> str:
    tracking = _read_text(snapshot_dir / "tracking.md")
    memory = _read_text(snapshot_dir / "memory.md")
    context = _read_text(snapshot_dir / "context.md")
    sent = _read_text(snapshot_dir / "sent.md")
    return "\n\n".join(
        [
            "## tracking.md\n\n" + tracking.rstrip(),
            "## memory.md\n\n" + memory.rstrip(),
            "## context.md\n\n" + context.rstrip(),
            "## sent.md\n\n" + sent.rstrip(),
            "## Output format reminder\n\n"
            "Return a single raw JSON object only (no markdown fences or prose) using "
            'exact top-level key "candidates" (each item includes "draft").\n'
            'Empty result: {"candidates": []}',
        ]
    )


def _strip_reasoning_blocks(text: str) -> str:
    """Drop UTF-8 BOM and closed reasoning tags before JSON extraction."""
    cleaned = text.lstrip("\ufeff")
    cleaned = _REASONING_BLOCK_RE.sub("", cleaned)
    return cleaned.strip()


def _strip_trailing_commas(text: str) -> str:
    """Remove trailing commas before ``}`` or ``]`` outside JSON string literals."""
    out: list[str] = []
    in_string = False
    escaped = False
    length = len(text)
    index = 0
    while index < length:
        ch = text[index]
        if in_string:
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            index += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            index += 1
            continue
        if ch == ",":
            lookahead = index + 1
            while lookahead < length and text[lookahead] in " \t\r\n":
                lookahead += 1
            if lookahead < length and text[lookahead] in "}]":
                index += 1
                continue
        out.append(ch)
        index += 1
    return "".join(out)


def _decode_json_object(candidate: str) -> dict[str, Any] | None:
    """Parse one candidate string as a JSON object, retrying once without trailing commas."""
    text = candidate.strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        try:
            parsed = json.loads(_strip_trailing_commas(text))
        except (TypeError, ValueError):
            return None
    return dict(parsed) if isinstance(parsed, Mapping) else None


def _find_balanced_object_end(text: str, start: int) -> int | None:
    """Return index right after the matching ``}`` for ``text[start] == '{'``."""
    depth = 0
    in_string = False
    escaped = False
    for index in range(start, len(text)):
        ch = text[index]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return index + 1
    return None


def _extract_balanced_json_objects(text: str) -> list[dict[str, Any]]:
    """Scan *text* for balanced JSON objects without being fooled by braces inside strings."""
    decoder = json.JSONDecoder()
    objects: list[dict[str, Any]] = []
    index = 0
    length = len(text)
    while index < length:
        brace = text.find("{", index)
        if brace < 0:
            break
        try:
            parsed, end = decoder.raw_decode(text, brace)
        except ValueError:
            end = _find_balanced_object_end(text, brace)
            if end is None:
                index = brace + 1
                continue
            decoded = _decode_json_object(text[brace:end])
            if decoded is not None:
                objects.append(decoded)
                index = end
                continue
            index = brace + 1
            continue
        if isinstance(parsed, Mapping):
            objects.append(dict(parsed))
        index = end
    return objects


def _extract_fenced_blocks(text: str) -> list[str]:
    """Return bodies of closed markdown code fences in *text*."""
    return [match.group(1).strip() for match in _FENCED_BLOCK_RE.finditer(text)]


def _pick_preferred_object(
    objects: list[dict[str, Any]],
    preferred_keys: tuple[str, ...],
) -> dict[str, Any] | None:
    """Return the last object carrying any preferred key (handles example-then-answer)."""
    for obj in reversed(objects):
        if any(key in obj for key in preferred_keys):
            return obj
    return None


def _extract_json_object(
    text: str,
    *,
    preferred_keys: tuple[str, ...] = ("candidates",),
) -> dict[str, Any]:
    """Extract a JSON object from raw, reasoning-wrapped, fenced, or prose-padded text."""
    cleaned = _strip_reasoning_blocks(text)
    if not cleaned:
        raise WorkerOutputError("worker response was empty")
    direct = _decode_json_object(cleaned)
    if direct is not None:
        return direct

    candidates: list[dict[str, Any]] = []
    for block in _extract_fenced_blocks(cleaned):
        decoded = _decode_json_object(block)
        if decoded is not None:
            candidates.append(decoded)
        else:
            candidates.extend(_extract_balanced_json_objects(block))
    preferred = _pick_preferred_object(candidates, preferred_keys)
    if preferred is not None:
        return preferred

    # Some proxies truncate the closing fence even when the JSON body is complete.
    unclosed = _UNCLOSED_FENCE_RE.search(cleaned)
    if unclosed is not None:
        tail = unclosed.group(1).strip()
        decoded = _decode_json_object(tail)
        if decoded is not None:
            candidates.append(decoded)
        else:
            candidates.extend(_extract_balanced_json_objects(tail))
        preferred = _pick_preferred_object(candidates, preferred_keys)
        if preferred is not None:
            return preferred

    scanned = _extract_balanced_json_objects(cleaned)
    preferred = _pick_preferred_object(scanned, preferred_keys)
    if preferred is not None:
        return preferred

    all_objects = candidates or scanned
    if all_objects:
        # Return the decoded object so top-level validation reports the unexpected keys.
        return all_objects[0]
    raise WorkerOutputError("worker response was not valid JSON")


def _structured_payload(result: Any) -> dict[str, Any]:
    parsed = getattr(result, "parsed", None)
    if parsed is not None:
        if not isinstance(parsed, Mapping):
            raise WorkerOutputError("worker response must be a JSON object")
        return dict(parsed)
    if isinstance(result, Mapping):
        return dict(result)
    text = getattr(result, "text", None)
    if text is None or not str(text).strip():
        raise WorkerOutputError("worker response was empty")
    return _extract_json_object(str(text))


def _validate_worker_payload(payload: Mapping[str, Any], *, worker: str) -> dict[str, Any]:
    """Enforce top-level worker JSON shape so wrong root keys never look like zero items."""
    if "candidates" not in payload:
        keys = sorted(str(key) for key in payload.keys())
        raise WorkerOutputError(
            f"worker response missing required key 'candidates' (got keys: {keys})"
        )
    if not isinstance(payload["candidates"], list):
        raise WorkerOutputError("worker response field 'candidates' must be a list")
    normalized = dict(payload)
    if worker == "worker1":
        if "tracking_upserts" not in normalized or normalized["tracking_upserts"] is None:
            normalized["tracking_upserts"] = []
        elif not isinstance(normalized["tracking_upserts"], list):
            raise WorkerOutputError("worker response field 'tracking_upserts' must be a list")
    return normalized


def _raw_candidate_count(result: Any) -> int | None:
    """Count candidates straight from the structured reply without validating them."""
    payload = getattr(result, "parsed", None)
    if not isinstance(payload, Mapping):
        return None
    candidates = payload.get("candidates")
    return len(candidates) if isinstance(candidates, list) else None


def _require_text(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise WorkerOutputError(f"candidate field {field!r} is required")
    return text


def _extract_source_numbers(ref: Any) -> list[int]:
    if isinstance(ref, int):
        return [ref]
    text = str(ref).strip()
    if text.isdigit():
        return [int(text)]
    matches = re.findall(r"\[?\s*source:\s*(\d+)\s*\]?|\[(\d+)\]", text, re.IGNORECASE)
    nums: list[int] = []
    for g1, g2 in matches:
        val = g1 or g2
        if val:
            nums.append(int(val))
    return nums


def _normalize_candidate(
    candidate: Mapping[str, Any],
    *,
    require_draft: bool,
    valid_sources: Mapping[int, Any] | None = None,
) -> dict[str, Any]:
    priority = str(candidate.get("priority") or "").strip().lower()
    if priority not in ("regular", "high"):
        raise WorkerOutputError("candidate priority must be regular or high")
    refs = candidate.get("evidence_refs")
    if isinstance(refs, str) and refs.strip():
        refs = [refs]
    if not isinstance(refs, list) or not refs:
        raise WorkerOutputError("candidate evidence_refs must be a non-empty list")
    normalized_refs: list[str] = []
    for ref in refs:
        nums = _extract_source_numbers(ref)
        if not nums:
            raise WorkerOutputError(f"invalid evidence_ref {ref!r}; expected [source:N]")
        for num in nums:
            if valid_sources is not None and num not in valid_sources:
                raise WorkerOutputError(f"evidence_ref [source:{num}] does not exist in snapshot")
            tag = f"[source:{num}]"
            if tag not in normalized_refs:
                normalized_refs.append(tag)
    if not normalized_refs:
        raise WorkerOutputError("candidate evidence_refs must be a non-empty list")
    normalized = {
        "title": _require_text(candidate.get("title"), "title"),
        "priority": priority,
        "relevant_until": _require_text(candidate.get("relevant_until"), "relevant_until"),
        "why_it_matters": _require_text(candidate.get("why_it_matters"), "why_it_matters"),
        "evidence_refs": normalized_refs,
        "proposed_action": _require_text(candidate.get("proposed_action"), "proposed_action"),
        "what_remains": _require_text(candidate.get("what_remains"), "what_remains"),
    }
    if require_draft:
        normalized["draft"] = _require_text(candidate.get("draft"), "draft")
    return normalized


def _render_candidate(item: Mapping[str, Any]) -> str:
    refs = item.get("evidence_refs")
    if isinstance(refs, str):
        try:
            refs = json.loads(refs)
        except ValueError:
            refs = [refs]
    refs_text = ", ".join(str(ref) for ref in (refs or [])) or "—"
    lines = [
        f"## [item:{item['item_num']}] {item['title']}",
        f"- Priority: {item['priority']}",
        f"- Relevant until: {item['relevant_until']}",
        f"- Why it matters: {item['why_it_matters']}",
        f"- Evidence refs: {refs_text}",
        f"- Proposed action: {item['proposed_action']}",
        f"- What remains: {item['what_remains']}",
    ]
    if item.get("draft") is not None:
        lines.extend(["", "Draft:", str(item["draft"])])
    return "\n".join(lines)


def _render_opportunities(items: list[dict]) -> str:
    blocks = ["# Opportunities"]
    blocks.extend(_render_candidate(item) for item in items)
    if not items:
        blocks.append("(no conversation-driven candidates)")
    return "\n\n".join(blocks) + "\n"


def _render_prepared(items: list[dict]) -> str:
    blocks = ["# Prepared drafts"]
    blocks.extend(_render_candidate(item) for item in items)
    if not items:
        blocks.append("(no time-sensitive candidates)")
    return "\n\n".join(blocks) + "\n"


def _extract_source_block(snapshot_dir: Path, number: int, entry: Mapping[str, Any]) -> str | None:
    """Return the original snapshot block containing the marker, if it can be isolated."""
    path = snapshot_dir / str(entry.get("file") or "")
    text = _read_text(path)
    if not text:
        return None
    marker = f"[source:{number}]"
    lines = text.splitlines()
    marker_index = next((index for index, line in enumerate(lines) if marker in line), None)
    if marker_index is None:
        return None

    marker_line = lines[marker_index].strip()
    if marker_line.startswith("## "):
        start = marker_index
    else:
        start = marker_index
        while start > 0 and not lines[start].lstrip().startswith("## "):
            start -= 1

    # Tracking, memory, sent, scheduled, and context blocks begin with a
    # source-bearing heading. Conversation blocks begin with a surface heading
    # and carry their marker on a nested metadata line instead.
    conversation_block = not marker_line.startswith("## ")
    end = len(lines)
    for index in range(start + 1, len(lines)):
        stripped = lines[index].lstrip()
        if conversation_block:
            next_group = stripped in {"# New", "# Earlier"} or stripped.startswith(
                ("# New ·", "# Earlier ·")
            )
            next_message = stripped.startswith("## ") and any(
                "- [source:" in following for following in lines[index + 1 : index + 3]
            )
            if next_group or next_message:
                end = index
                break
        elif stripped.startswith("## [source:"):
            end = index
            break

    block = "\n".join(lines[start:end]).strip()
    return block or None


def _render_source_block(
    snapshot_dir: Path,
    number: int,
    entry: Mapping[str, Any],
) -> str:
    block = _extract_source_block(snapshot_dir, number, entry)
    if block is None:
        text = str(entry.get("text") or "").strip()
        block = "\n".join(
            [
                f"- Snapshot file: {entry.get('file') or '—'}",
                f"- Timestamp: {entry.get('timestamp') or '—'}",
                f"- Origin: {entry.get('origin') or '—'}",
                "",
                text or "(no inline text)",
            ]
        )
        return f"## [source:{number}] {entry.get('kind') or 'unknown'} · {entry.get('origin') or '—'}\n\n{block}"
    if block.splitlines() and block.splitlines()[0].startswith("## [source:"):
        return block
    return (
        f"## [source:{number}] {entry.get('kind') or 'unknown'} · {entry.get('origin') or '—'}\n\n"
        f"{block}"
    )


def _extract_ref_numbers(refs: Any) -> set[int]:
    if isinstance(refs, str):
        try:
            decoded = json.loads(refs)
        except ValueError:
            values = [refs]
        else:
            values = decoded if isinstance(decoded, list) else [refs]
    elif isinstance(refs, list):
        values = refs
    else:
        values = []
    numbers: set[int] = set()
    for ref in values:
        for num in _extract_source_numbers(ref):
            numbers.add(num)
    return numbers


def _render_sources(items: list[dict], registry: SourceRegistry, snapshot_dir: Path) -> str:
    cited: set[int] = set()
    for item in items:
        cited.update(_extract_ref_numbers(item.get("evidence_refs")))
    blocks = ["# Sources", "", "## Cited evidence"]
    valid_numbers = sorted(number for number in cited if number in registry.mapping)
    for number in valid_numbers:
        blocks.append(_render_source_block(snapshot_dir, number, registry.mapping[number]))
    if not valid_numbers:
        blocks.append("(no cited evidence)")

    sent_entries = sorted(
        (
            (number, entry)
            for number, entry in registry.mapping.items()
            if entry.get("kind") == "sent"
        ),
        key=lambda pair: pair[0],
    )
    blocks.extend(
        [
            "",
            "## 7-day sent summary",
            "",
            f"Delivered proactive messages in the last 7 days: {len(sent_entries)}",
        ]
    )
    for number, entry in sent_entries:
        blocks.append(
            f"- [source:{number}] {entry.get('timestamp') or '—'} · {entry.get('text') or ''}".rstrip()
        )
    return "\n\n".join(blocks) + "\n"


def _is_host_schema_error(exc: BaseException) -> bool:
    """True only for schema/JSON rejection raised by the host structured-output layer."""
    if isinstance(exc, json.JSONDecodeError):
        return True
    if not isinstance(exc, ValueError):
        return False
    message = str(exc).lower()
    return "did not match schema" in message or "structured output" in message


def _invoke_worker_llm(
    llm: Any,
    *,
    wire_mode: str,
    instructions: str,
    system_prompt: str,
    user_text: str,
    json_schema: Mapping[str, Any],
    schema_name: str,
    timeout: float,
    purpose: str,
) -> Any:
    """Invoke the worker using the requested wire strategy."""
    if wire_mode == "prompt" and callable(getattr(llm, "complete", None)):
        return llm.complete(
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_text},
            ],
            temperature=WORKER_TEMPERATURE,
            timeout=timeout,
            purpose=purpose,
        )
    if wire_mode == "json_object":
        return llm.complete_structured(
            instructions=instructions,
            system_prompt=system_prompt,
            input=[{"type": "text", "text": user_text}],
            json_mode=True,
            schema_name=schema_name,
            temperature=WORKER_TEMPERATURE,
            timeout=timeout,
            purpose=purpose,
        )
    if wire_mode == "prompt":
        # Compatibility fallback for minimal clients exposing only complete_structured.
        return llm.complete_structured(
            instructions=instructions,
            system_prompt=system_prompt,
            input=[{"type": "text", "text": user_text}],
            json_mode=False,
            json_schema=None,
            schema_name=schema_name,
            temperature=WORKER_TEMPERATURE,
            timeout=timeout,
            purpose=purpose,
        )
    return llm.complete_structured(
        instructions=instructions,
        system_prompt=system_prompt,
        input=[{"type": "text", "text": user_text}],
        json_schema=json_schema,
        schema_name=schema_name,
        temperature=WORKER_TEMPERATURE,
        timeout=timeout,
        purpose=purpose,
    )


def _call_worker(
    llm: Any,
    *,
    worker: str,
    purpose: str,
    schema_name: str,
    instructions: str,
    system_prompt: str,
    text: str,
    json_schema: Mapping[str, Any],
    timeout: float,
    run_id: str,
    wire_mode: str = "json_schema",
) -> Any:
    """Run one worker LLM call with lifecycle logging around it."""
    logger = log.logger("workers")
    log.info(
        logger,
        "worker.started",
        stage="stage2",
        run_id=run_id,
        worker=worker,
        purpose=purpose,
        schema=schema_name,
        mode=wire_mode,
        timeout_seconds=timeout,
    )
    started = monotonic()
    try:
        response = _invoke_worker_llm(
            llm,
            wire_mode=wire_mode,
            instructions=instructions,
            system_prompt=system_prompt,
            user_text=text,
            json_schema=json_schema,
            schema_name=schema_name,
            timeout=timeout,
            purpose=purpose,
        )
    except Exception as exc:
        log.error_event(
            logger,
            "worker.failed",
            exc,
            stage="stage2",
            run_id=run_id,
            worker=worker,
            purpose=purpose,
            mode=wire_mode,
            duration_ms=log.elapsed_ms(started),
        )
        raise
    log.info(
        logger,
        "worker.finished",
        stage="stage2",
        run_id=run_id,
        worker=worker,
        purpose=purpose,
        mode=wire_mode,
        duration_ms=log.elapsed_ms(started),
        candidate_count=_raw_candidate_count(response),
    )
    return response


def _build_repair_user_text(
    *,
    worker: str,
    original_user_text: str,
    raw_text: str,
    error_detail: str,
) -> str:
    """Build a bounded repair prompt for a single format-recovery attempt."""
    empty_example = (
        '{"tracking_upserts": [], "candidates": []}'
        if worker == "worker1"
        else '{"candidates": []}'
    )
    trimmed_raw = raw_text.strip()
    if trimmed_raw:
        if len(trimmed_raw) > MAX_REPAIR_RAW_CHARS:
            trimmed_raw = trimmed_raw[:MAX_REPAIR_RAW_CHARS]
        return "\n\n".join(
            [
                "Your previous response did not satisfy the required JSON output contract.",
                f"Validation error: {error_detail}",
                "Rewrite the previous response as a single raw JSON object only "
                "(no markdown code fences and no commentary) matching the schema in the system prompt. "
                f"If there are no actionable items, return {empty_example}.",
                "## Previous response\n\n" + trimmed_raw,
            ]
        )
    return "\n\n".join(
        [
            original_user_text.rstrip(),
            "## Previous attempt validation error",
            f"The previous response failed validation: {error_detail}",
            "Return a single raw JSON object only (no markdown code fences and no commentary) "
            f"matching the schema in the system prompt. Empty result: {empty_example}",
        ]
    )


def _primary_and_retry_wire_modes(llm: Any, structured_output_mode: str) -> tuple[str, str | None]:
    """Choose the initial wire mode and optional single-shot fallback mode."""
    has_plain_complete = callable(getattr(llm, "complete", None))
    if structured_output_mode == "prompt":
        return "prompt", "prompt"
    if structured_output_mode == "json_object":
        return "json_object", ("prompt" if has_plain_complete else None)
    if structured_output_mode == "json_schema":
        return "json_schema", "json_schema"
    # In auto mode, downgrade only when the client supports plain-text complete().
    return "json_schema", ("prompt" if has_plain_complete else None)


def _parse_worker_payload(response: Any, *, worker: str, run_id: str) -> dict[str, Any]:
    try:
        payload = _structured_payload(response)
        return _validate_worker_payload(payload, worker=worker)
    except WorkerOutputError as exc:
        log.error_event(
            log.logger("workers"),
            "worker.parse_failed",
            exc,
            stage="stage2",
            run_id=run_id,
            worker=worker,
        )
        raise


def _run_worker(
    llm: Any,
    *,
    worker: str,
    worker_kind: str,
    purpose: str,
    schema_name: str,
    system_prompt: str,
    user_text: str,
    json_schema: Mapping[str, Any],
    require_draft: bool,
    valid_sources: Mapping[int, Any],
    timeout: float,
    run_id: str,
    structured_output_mode: str,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Run one worker with strict top-level validation and at most one format repair retry."""
    logger = log.logger("workers")
    primary_mode, retry_mode = _primary_and_retry_wire_modes(llm, structured_output_mode)

    first_error: BaseException | None = None
    failure_reason = ""
    raw_text = ""
    payload: dict[str, Any] | None = None

    try:
        response = _call_worker(
            llm,
            worker=worker,
            purpose=purpose,
            schema_name=schema_name,
            instructions=WORKER_STRUCTURED_INSTRUCTIONS,
            system_prompt=system_prompt,
            text=user_text,
            json_schema=json_schema,
            timeout=timeout,
            run_id=run_id,
            wire_mode=primary_mode,
        )
    except Exception as exc:
        if not _is_host_schema_error(exc):
            raise
        first_error = exc
        failure_reason = "schema_error"
    else:
        raw_text = str(getattr(response, "text", None) or "")
        try:
            payload = _validate_worker_payload(_structured_payload(response), worker=worker)
        except WorkerOutputError as exc:
            first_error = exc
            failure_reason = (
                "contract_failed"
                if "missing required key" in str(exc) or "must be a list" in str(exc)
                else "parse_failed"
            )

    if payload is None:
        assert first_error is not None
        if retry_mode is None:
            wrapped = (
                first_error
                if isinstance(first_error, WorkerOutputError)
                else WorkerOutputError(str(first_error))
            )
            log.error_event(
                logger,
                "worker.parse_failed",
                wrapped,
                stage="stage2",
                run_id=run_id,
                worker=worker,
                mode=primary_mode,
                reason=failure_reason,
            )
            raise wrapped from first_error

        log.warning(
            logger,
            "worker.retry",
            stage="stage2",
            run_id=run_id,
            worker=worker,
            mode=retry_mode,
            reason=failure_reason,
            error_type=type(first_error).__name__,
        )
        repair_text = _build_repair_user_text(
            worker=worker,
            original_user_text=user_text,
            raw_text=raw_text,
            error_detail=str(first_error),
        )
        try:
            retry_response = _call_worker(
                llm,
                worker=worker,
                purpose=f"{purpose}_repair",
                schema_name=schema_name,
                instructions=WORKER_STRUCTURED_INSTRUCTIONS,
                system_prompt=system_prompt,
                text=repair_text,
                json_schema=json_schema,
                timeout=timeout,
                run_id=run_id,
                wire_mode=retry_mode,
            )
        except Exception as exc:
            if not _is_host_schema_error(exc):
                raise
            wrapped = WorkerOutputError(str(exc))
            log.error_event(
                logger,
                "worker.parse_failed",
                wrapped,
                stage="stage2",
                run_id=run_id,
                worker=worker,
                mode=retry_mode,
                reason="schema_error",
            )
            raise wrapped from exc
        try:
            payload = _validate_worker_payload(_structured_payload(retry_response), worker=worker)
        except WorkerOutputError as exc:
            log.error_event(
                logger,
                "worker.parse_failed",
                exc,
                stage="stage2",
                run_id=run_id,
                worker=worker,
                mode=retry_mode,
                reason="parse_failed",
            )
            raise

    candidates = _normalize_candidates(
        payload,
        worker=worker,
        worker_kind=worker_kind,
        require_draft=require_draft,
        valid_sources=valid_sources,
        run_id=run_id,
    )
    return payload, candidates


def _normalize_candidates(
    payload: Mapping[str, Any],
    *,
    worker: str,
    worker_kind: str,
    require_draft: bool,
    valid_sources: Mapping[int, Any],
    run_id: str,
) -> list[dict[str, Any]]:
    try:
        return [
            _normalize_candidate(candidate, require_draft=require_draft, valid_sources=valid_sources)
            for candidate in (payload.get("candidates") or [])
            if isinstance(candidate, Mapping)
        ]
    except WorkerOutputError as exc:
        log.error_event(
            log.logger("workers"),
            "worker.normalize_failed",
            exc,
            stage="stage2",
            run_id=run_id,
            worker=worker,
            worker_kind=worker_kind,
        )
        raise


def _apply_tracking_upserts(upserts: list[dict], *, run_id: str) -> list[dict]:
    """Apply worker upserts and log outcome counts only — never goal text.

    ``reason="closed"`` means the target was already closed and the upsert was
    skipped, so it is reported as ``skipped_closed_count`` rather than implying
    the research worker closed a goal.
    """
    outcomes = storage.apply_worker_tracking_upserts(list(upserts or []))
    counts = {"created": 0, "updated": 0, "skipped_closed": 0, "invalid": 0}
    for outcome in outcomes:
        reason = str(outcome.get("reason") or "")
        if reason in {"created", "updated"}:
            counts[reason] += 1
        elif reason == "closed":
            counts["skipped_closed"] += 1
        else:
            counts["invalid"] += 1
    log.info(
        log.logger("workers"),
        "tracking.upserts",
        stage="stage2",
        run_id=run_id,
        created_count=counts["created"],
        updated_count=counts["updated"],
        skipped_closed_count=counts["skipped_closed"],
        invalid_count=counts["invalid"],
    )
    return outcomes


def run_stage2(snapshot_result: Mapping[str, Any], *, llm_client: Any = None) -> dict[str, Any]:
    """Run Stage 2 and record run-level start, outcome and failure events."""
    logger = log.logger("workers")
    run_id = str(snapshot_result.get("run_id") or "")
    started = monotonic()
    log.info(
        logger,
        "stage2.start",
        stage="stage2",
        run_id=run_id,
        snapshot_dir=snapshot_result.get("snapshot_dir"),
        timeout_seconds=snapshot_result.get("worker_timeout_seconds"),
    )
    try:
        result = _run_stage2(snapshot_result, llm_client=llm_client)
    except Exception as exc:
        log.error_event(
            logger,
            "stage2.failed",
            exc,
            stage="stage2",
            run_id=run_id,
            duration_ms=log.elapsed_ms(started),
        )
        raise
    log.info(
        logger,
        "stage2.finished",
        stage="stage2",
        run_id=run_id,
        candidate_count=result["candidate_count"],
        checkpoint_status=result["checkpoint_status"],
        duration_ms=log.elapsed_ms(started),
    )
    return result


def _run_stage2(snapshot_result: Mapping[str, Any], *, llm_client: Any = None) -> dict[str, Any]:
    """Run both partitioned workers, persist candidates, and decide the wake gate."""
    logger = log.logger("workers")
    llm = _resolve_llm(llm_client)
    snapshot_dir = Path(snapshot_result["snapshot_dir"])
    run_id = str(snapshot_result["run_id"])
    window_start = _parse_timestamp(snapshot_result.get("window_start_utc"))
    if window_start is None:
        window_start = datetime.now(timezone.utc)
    registry = SourceRegistry(snapshot_result.get("source_map") or {})

    storage.create_checkpoint(
        run_id,
        str(snapshot_dir),
        str(snapshot_result.get("window_start_utc") or ""),
        str(snapshot_result.get("window_end_utc") or ""),
        status="pending",
        candidate_count=0,
    )
    log.info(
        logger,
        "checkpoint.created",
        stage="stage2",
        run_id=run_id,
        snapshot_dir=str(snapshot_dir),
        window_start_utc=snapshot_result.get("window_start_utc"),
        window_end_utc=snapshot_result.get("window_end_utc"),
        checkpoint_status="pending",
    )

    worker_timeout = float(
        snapshot_result.get("worker_timeout_seconds") or DEFAULT_WORKER_TIMEOUT_SECONDS
    )
    structured_output_mode = normalize_structured_output_mode(
        (snapshot_result.get("config") or {}).get("worker_structured_output")
    )

    # Validate Worker 1 candidates before persisting tracking upserts or calling Worker 2
    # so a malformed Worker 1 reply cannot leave partial tracking updates behind.
    worker1_payload, worker1_candidates = _run_worker(
        llm,
        worker="worker1",
        worker_kind="opportunities",
        purpose="proactive_worker1_opportunities",
        schema_name="worker1_opportunities_schema",
        system_prompt=WORKER1_INSTRUCTIONS,
        user_text=_worker1_input(snapshot_dir, Path(snapshot_result["preferences_path"])),
        json_schema=WORKER1_OPPORTUNITIES_SCHEMA,
        require_draft=False,
        valid_sources=registry.mapping,
        timeout=worker_timeout,
        run_id=run_id,
        structured_output_mode=structured_output_mode,
    )
    _apply_tracking_upserts(worker1_payload.get("tracking_upserts") or [], run_id=run_id)

    active_goals = storage.list_tracking_items(status="active")
    updated_tracking, _, _ = snapshot_module._render_tracking(
        active_goals,
        registry,
        window_start=window_start,
        config=snapshot_result.get("config") or snapshot_module.DEFAULT_CONFIG,
    )
    snapshot_module._write_private_file(snapshot_dir / "tracking.md", updated_tracking)

    _, worker2_candidates = _run_worker(
        llm,
        worker="worker2",
        worker_kind="prepared",
        purpose="proactive_worker2_prepared",
        schema_name="worker2_prepared_schema",
        system_prompt=WORKER2_INSTRUCTIONS,
        user_text=_worker2_input(snapshot_dir),
        json_schema=WORKER2_PREPARED_SCHEMA,
        require_draft=True,
        valid_sources=registry.mapping,
        timeout=worker_timeout,
        run_id=run_id,
        structured_output_mode=structured_output_mode,
    )

    item_num = 1
    for candidate in worker1_candidates:
        storage.add_candidate_item(run_id, item_num, "opportunities", candidate)
        item_num += 1
    for candidate in worker2_candidates:
        storage.add_candidate_item(run_id, item_num, "prepared", candidate)
        item_num += 1

    persisted = storage.list_candidate_items(run_id)
    opportunities = [item for item in persisted if item["worker_kind"] == "opportunities"]
    prepared = [item for item in persisted if item["worker_kind"] == "prepared"]
    candidate_count = len(persisted)

    opportunities_text = _render_opportunities(opportunities)
    prepared_text = _render_prepared(prepared)
    sources_text = _render_sources(persisted, registry, snapshot_dir)
    snapshot_module._write_private_file(snapshot_dir / "opportunities.md", opportunities_text)
    snapshot_module._write_private_file(snapshot_dir / "prepared.md", prepared_text)
    snapshot_module._write_private_file(snapshot_dir / "sources.md", sources_text)

    # Zero candidates can advance the scan watermark immediately; any candidate
    # stays pending until the editorial gate records every send/skip decision.
    if candidate_count == 0:
        storage.commit_checkpoint(run_id, candidate_count=0)
        checkpoint_status = "committed"
    else:
        storage.set_checkpoint_pending(run_id, candidate_count)
        checkpoint_status = "pending"

    log.info(
        logger,
        "stage2.candidates",
        stage="stage2",
        run_id=run_id,
        candidate_count=candidate_count,
        source_count=len(registry.mapping),
        checkpoint_status=checkpoint_status,
        opportunities_count=len(opportunities),
        prepared_count=len(prepared),
    )
    if checkpoint_status == "committed":
        log.info(
            logger,
            "stage2.committed",
            stage="stage2",
            run_id=run_id,
            candidate_count=0,
            checkpoint_status="committed",
        )
    else:
        log.info(
            logger,
            "stage2.pending",
            stage="stage2",
            run_id=run_id,
            candidate_count=candidate_count,
            checkpoint_status="pending",
        )
        # Candidates stay pending for the editorial gate, which emits the handoff.
        log.info(
            logger,
            "stage2.handoff",
            stage="stage2",
            run_id=run_id,
            candidate_count=candidate_count,
            checkpoint_status="pending",
        )

    return {
        "run_id": run_id,
        "candidate_count": candidate_count,
        "checkpoint_status": checkpoint_status,
        "candidates": persisted,
        "opportunities": opportunities_text,
        "prepared": prepared_text,
        "sources": sources_text,
        "source_map": registry.mapping,
        "source_count": len(registry.mapping),
    }


__all__ = [
    "DEFAULT_STRUCTURED_OUTPUT_MODE",
    "STRUCTURED_OUTPUT_MODES",
    "SourceRegistry",
    "WorkerOutputError",
    "WORKER1_INSTRUCTIONS",
    "WORKER2_INSTRUCTIONS",
    "normalize_structured_output_mode",
    "run_stage2",
    "set_host_llm",
]
