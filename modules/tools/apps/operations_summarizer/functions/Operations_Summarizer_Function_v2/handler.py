"""
Operations Summarizer v2 — Cognite Functions entry point.

Configuration is resolved from the config node, then ``data`` overrides.
Prompts and defaults come from the config node. Mirrors the app's 5-type summary generation model.

Configuration via ``data`` parameter (all fields optional):
    {
        "selected_agent":              str   - agent external_id (created automatically if omitted)
        "agent_instructions":          str   - custom agent system instructions
        "summary_period_start":        str   - "YYYY-MM-DD", "auto", or a preset:
                                               "last 24 hours" | "last 72 hours" | "last week"
                                               "last month" | "last quarter"  (default: last week)
        "summary_period_end":          str   - "YYYY-MM-DD" or "auto"   (ignored when using a preset)
        "summary_contents":            dict  - per-type bool flags (assets, files, work_orders, ...)
        "prompt_templates":            dict  - per-type prompt templates (overrides defaults)
        "summary_space":               str   - space to save results in (default: config node)
        "chunk_size":                  int   - instances per chunk      (default: config node)
        "holistic_summary_template":   str   - template for holistic roll-up
        "save_to_cdf":                 bool  - save result to CDF       (default: True)
        "generate_pdf":                bool  - produce PDF               (default: True)
        "fusion_domain":               str   - for Fusion file URLs
        "task":                        str   - "summary" (default) or "podcast"
        "persona_key":                 str   - optional preset that limits data types
                                               ("engineer" summarizes work_orders only)
    }

Podcast calls (``task`` = ``"podcast"``) also accept:
    {
        "summary_markdown":      str
        "summary_external_id":   str
        "summary_space":         str
        "podcast_agent_id":      str
        "podcast_instructions":  str
        "voice":                 str   - TTS voice (default: "en-US-AndrewMultilingualNeural")
        "speed":                 float
        "generate_audio":        bool
        "source_summary_id":     str
        "save_to_cdf":           bool
        "fusion_domain":         str
        "start_date":            str
        "end_date":              str
    }
"""

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

from agent_utils import ensure_agent_exists
from cdf_helpers import CDFHelper
from cognite.client import CogniteClient
from config import (
    DATA_TYPE_CONFIGS,
    DATA_TYPE_ORDER,
    get_config,
    runtime,
)
from data_retrieval import FetchRequest, fetch_instances_for_data_type
from logging_utils import log
from markdown_assembly import SummaryMarkdownOptions, compile_summary_markdown
from pdf_generation import SummaryDocument, save_summary_to_cdf
from podcast_handler import handle_podcast
from summary_generation import SummaryContext, process_dataset, process_work_orders
from utils import strip_html_tags

# =============================================================================
# MAIN HANDLER
# =============================================================================


def handle(
    data: dict | None = None,
    client: CogniteClient = None,
    secrets: dict | None = None,
    function_call_info: dict | None = None,
) -> dict:
    """Cognite Functions entry-point. ``task`` ``podcast`` runs podcast generation."""
    data = data or {}
    if data.get("task") == "podcast":
        return handle_podcast(data, client, secrets, function_call_info)
    return _handle_summary(data, client)


@dataclass
class _FetchedType:
    """Rows fetched for one data type, how the fetch was capped, and any truncation warning."""

    rows: list
    truncation: dict
    warning: str | None


@dataclass(frozen=True)
class _SummaryRun:
    """Resolved inputs shared by the summary steps of one handler call."""

    client: CogniteClient
    cfg: dict
    summary_contents: dict[str, bool]
    start_date: date
    end_date: date
    start_dt: datetime
    end_dt: datetime
    context: SummaryContext


@dataclass
class _TypesOutcome:
    """Aggregated result of summarising every selected data type."""

    sections: list[str] = field(default_factory=list)
    truncation_warnings: list[str] = field(default_factory=list)
    instance_counts: dict = field(default_factory=dict)
    data_type_truncation: dict = field(default_factory=dict)
    failed_types: list[str] = field(default_factory=list)


def _handle_summary(
    data: dict | None = None,
    client: CogniteClient = None,
) -> dict:
    """Generate an operations summary from the config node."""
    try:
        data = data or {}

        log("INFO", "OPERATIONS SUMMARIZER v2 STARTED")

        cfg = get_config(data, client)
        summary_contents = _resolve_summary_contents(cfg, data)
        if not any(summary_contents.values()):
            return {
                "markdown": "",
                "success": False,
                "error": "summary_contents must enable at least one data type",
            }
        log("INFO", "Summary content types selected")

        start_date, end_date, period_error = _resolve_period(data)
        if period_error or start_date is None or end_date is None:
            return {"markdown": "", "success": False, "error": period_error or "Summary period could not be resolved"}
        log("INFO", "Summary period resolved")

        start_dt, end_dt = _period_bounds(start_date, end_date)

        log("INFO", "Ensuring agent exists...")
        selected_agent = ensure_agent_exists(
            client,
            agent_id=data.get("selected_agent"),
            instructions=cfg["agent_instructions"],
        )
        log("INFO", "Summary agent ready")

        run = _SummaryRun(
            client,
            cfg,
            summary_contents,
            start_date,
            end_date,
            start_dt,
            end_dt,
            SummaryContext(CDFHelper(client), selected_agent, start_dt, end_dt, cfg["prompt_templates"], cfg),
        )
        outcome = _summarize_types(run)

        if outcome.failed_types:
            return {
                "markdown": "",
                "success": False,
                "error": f"Failed to summarize: {', '.join(outcome.failed_types)}",
                "failed_types": outcome.failed_types,
                "instance_counts": outcome.instance_counts,
                "data_type_truncation": outcome.data_type_truncation,
            }

        full_text = strip_html_tags(
            compile_summary_markdown(
                outcome.sections,
                SummaryMarkdownOptions(
                    start_date,
                    end_date,
                    truncation_warnings=outcome.truncation_warnings or None,
                    include_work_orders=summary_contents.get("work_orders", False),
                ),
            )
        )
        result = {"markdown": full_text, "success": True}

        if cfg.get("save_to_cdf", True):
            try:
                result["cdf_result"] = _save_summary(run, full_text)
            except Exception as e:
                log("ERROR", "Error saving to CDF", include_traceback=True)
                return {
                    "markdown": full_text,
                    "success": False,
                    "error": f"Failed to save summary: {e}",
                    "instance_counts": outcome.instance_counts,
                    "data_type_truncation": outcome.data_type_truncation,
                    "truncation_warnings": outcome.truncation_warnings,
                }

        result["truncation_warnings"] = outcome.truncation_warnings
        result["instance_counts"] = outcome.instance_counts
        result["data_type_truncation"] = outcome.data_type_truncation

        log("INFO", "OPERATIONS SUMMARIZER v2 COMPLETED SUCCESSFULLY")
        return result

    except Exception as e:
        msg = f"Error generating summary: {e}"
        log("ERROR", "Error generating summary", include_traceback=True)
        return {"markdown": msg, "success": False, "error": msg}


def _resolve_summary_contents(cfg: dict, data: dict) -> dict[str, bool]:
    """Per-type flags: an explicit ``summary_contents`` overrides config unless a persona preset is set."""
    source = cfg["summary_contents"]
    explicit_contents = data.get("summary_contents")
    if isinstance(explicit_contents, dict) and not data.get("persona_key"):
        source = explicit_contents
    return {dt: bool(source.get(dt, False)) for dt in DATA_TYPE_ORDER}


def _period_bounds(start_date: date, end_date: date) -> tuple[datetime, datetime]:
    """Timezone-aware [start, end) bounds; the end date is inclusive in the summary period."""
    tz = timezone(timedelta(hours=runtime.timezone_offset_hours))
    start_dt = datetime.combine(start_date, datetime.min.time(), tzinfo=tz)
    end_dt = datetime.combine(end_date + timedelta(days=1), datetime.min.time(), tzinfo=tz)
    return start_dt, end_dt


def _summarize_types(run: _SummaryRun) -> _TypesOutcome:
    """Fetch and summarise every enabled data type; a failing type is recorded, not raised."""
    outcome = _TypesOutcome()
    for dt in DATA_TYPE_ORDER:
        if not run.summary_contents.get(dt, False):
            continue
        config = DATA_TYPE_CONFIGS.get(dt)
        if config is None:
            continue

        log("INFO", f"Processing {dt}...")
        try:
            space = run.cfg.get("data_instances_space") or runtime.data_instances_space or None
            request = FetchRequest(dt, config, run.start_dt, run.end_dt, space=space)
            fetched = _fetch_type(run.client, request)
            outcome.instance_counts[dt] = len(fetched.rows)
            outcome.data_type_truncation[dt] = fetched.truncation
            if fetched.warning:
                outcome.truncation_warnings.append(fetched.warning)

            section = _render_section(request, fetched.rows, run.context)
            if section:
                outcome.sections.append(section.lstrip("\n"))
        except Exception:
            log("ERROR", f"Error processing {dt}", include_traceback=True)
            outcome.failed_types.append(dt)
    return outcome


def _fetch_type(client: CogniteClient, request: FetchRequest) -> _FetchedType:
    """Fetch rows for one data type and describe whether the instance cap truncated them."""
    rows, truncated, had_more = fetch_instances_for_data_type(client, request)
    log("INFO", f"  -> {len(rows)} {request.data_type}")
    cut_off = bool(truncated and had_more)
    warning = (
        f"{request.data_type}: included up to {runtime.max_instances_per_datatype:,} instances; "
        "additional data exists in CDF."
        if cut_off
        else None
    )
    truncation = {"limit": runtime.max_instances_per_datatype, "had_more_in_cdf": cut_off}
    return _FetchedType(rows, truncation, warning)


def _render_section(request: FetchRequest, rows: list, summary_context: SummaryContext) -> str:
    """Markdown section for one data type; placeholder text when there are no rows."""
    dt, config = request.data_type, request.config
    is_work_orders = dt == "work_orders" and config.is_special_case
    if not rows:
        if is_work_orders:
            return "## Work orders\n\nNo work orders were completed, ongoing, or scheduled during the summary period."
        return f"\n### {config.display_name} (0)\nNo new {config.display_name.lower()} added during this period."
    if is_work_orders:
        _, section = process_work_orders(rows, summary_context)
    else:
        _, section = process_dataset(rows, dt, summary_context)
    return section


def _save_summary(run: _SummaryRun, full_text: str) -> dict:
    """Persist the summary (and optional PDF) to CDF. Raises on failure; the caller builds the error payload."""
    log("INFO", "Saving summary to CDF...")
    cdf_result = save_summary_to_cdf(
        run.client,
        SummaryDocument(
            full_text,
            str(run.start_date),
            str(run.end_date),
            generate_pdf=run.cfg.get("generate_pdf", True),
            fusion_domain=run.cfg.get("fusion_domain"),
            summary_space=run.cfg.get("summary_space"),
            content_types=[dt for dt in DATA_TYPE_ORDER if run.summary_contents.get(dt)],
        ),
    )
    log("INFO", "Summary saved to CDF")
    return cdf_result


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================


_RELATIVE_PERIODS = {
    "last 24 hours": 1,
    "last 72 hours": 3,
    "last week": 7,
    "last month": 30,
    "last quarter": 90,
}


def _resolve_period(data: dict) -> tuple[date | None, date | None, str | None]:
    """Return (start_date, end_date, error). Error is set instead of raising."""
    now = datetime.now(timezone(timedelta(hours=runtime.timezone_offset_hours)))
    default_days = runtime.summary_period_days

    raw_start = data.get("summary_period_start")
    raw_end = data.get("summary_period_end")
    if raw_start is not None and not isinstance(raw_start, str):
        return None, None, "summary_period_start must be a YYYY-MM-DD string"
    if raw_end is not None and not isinstance(raw_end, str):
        return None, None, "summary_period_end must be a YYYY-MM-DD string"

    contents = data.get("summary_contents")
    if contents is not None and not isinstance(contents, dict):
        return None, None, "summary_contents must be an object of data-type flags"

    preset = (raw_start or raw_end or "").strip().lower()
    if preset in _RELATIVE_PERIODS:
        end_date = now.date()
        start_date = (now - timedelta(days=_RELATIVE_PERIODS[preset])).date()
        log("INFO", "Relative summary period resolved")
        return start_date, end_date, None

    if not raw_start and not raw_end:
        end_date = now.date()
        start_date = (now - timedelta(days=default_days)).date()
        log("INFO", f"No period specified, defaulting to last {default_days} days")
        return start_date, end_date, None

    if raw_start == "auto" or raw_end == "auto":
        end_date = now.date()
        start_date = (now - timedelta(days=default_days)).date()
        if raw_start and raw_start != "auto":
            parsed, error = _parse_date(raw_start, "summary_period_start")
            if error:
                return None, None, error
            start_date = parsed
        if raw_end and raw_end != "auto":
            parsed, error = _parse_date(raw_end, "summary_period_end")
            if error:
                return None, None, error
            end_date = parsed
        return _check_order(start_date, end_date)

    if raw_start:
        start_date, error = _parse_date(raw_start, "summary_period_start")
        if error:
            return None, None, error
    else:
        start_date = (now - timedelta(days=default_days)).date()
    if raw_end:
        end_date, error = _parse_date(raw_end, "summary_period_end")
        if error:
            return None, None, error
    else:
        end_date = now.date()
    return _check_order(start_date, end_date)


def _check_order(start_date: date, end_date: date) -> tuple[date | None, date | None, str | None]:
    if start_date > end_date:
        return None, None, "summary_period_start must be on or before summary_period_end"
    return start_date, end_date, None


def _parse_date(value: str, field: str) -> tuple[date | None, str | None]:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date(), None
    except ValueError:
        return None, f"{field} must be YYYY-MM-DD, got {value!r}"
