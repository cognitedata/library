"""Podcast generation path for the unified operations function."""

from datetime import UTC, datetime

from app_config import load_app_config
from cdf_helpers import CDFHelper
from cognite.client import CogniteClient
from config import bind_from_node
from logging_utils import log
from podcast_config import get_podcast_config
from podcast_script import ensure_podcast_agent, generate_podcast_script
from save_results import PodcastSaveRequest, fetch_summary_text, save_podcast_to_cdf
from tts_engine import generate_audio, get_audio_mime_type


def handle_podcast(
    data: dict | None = None,
    client: CogniteClient | None = None,
    secrets: dict | None = None,
    function_call_info: dict | None = None,
) -> dict:
    """Generate a podcast script and optional audio from a saved summary."""
    data = data or {}
    log("INFO", "Podcast generation — start")

    try:
        cfg = get_podcast_config(data, client)
        if client is not None:
            bind_from_node(load_app_config(client))
        summary_space = cfg["summary_space"]
        podcast_agent_id = cfg["podcast_agent_id"]
        podcast_instructions = cfg["podcast_instructions"]
        voice = cfg["voice"]
        speed = cfg["speed"]
        do_audio = cfg["generate_audio"]
        do_save = cfg["save_to_cdf"]
        fusion_domain = cfg["fusion_domain"]

        start_date = data.get("start_date", datetime.now(UTC).strftime("%Y-%m-%d"))
        end_date = data.get("end_date", datetime.now(UTC).strftime("%Y-%m-%d"))

        source_summary_id = data.get("source_summary_id") or data.get("summary_external_id")

        summary_markdown = data.get("summary_markdown")
        summary_external_id = data.get("summary_external_id")
        resolved_summary_id: str | None = None

        if not summary_markdown:
            if summary_external_id:
                log("INFO", "[2/6] Fetching summary from CDF")
                summary_markdown, resolved_summary_id = fetch_summary_text(
                    client,
                    summary_external_id,
                    summary_space,
                )
            else:
                log("INFO", "[2/6] No summary provided — fetching most recent summary from CDF...")
                summary_markdown, resolved_summary_id = fetch_summary_text(
                    client,
                    None,
                    summary_space,
                )
        else:
            log("INFO", "[2/6] Using summary_markdown from data parameter")

        if not source_summary_id and resolved_summary_id:
            source_summary_id = resolved_summary_id

        if not summary_markdown or not summary_markdown.strip():
            return {
                "success": False,
                "error": "No summary text available. Provide summary_markdown or summary_external_id.",
            }

        log("INFO", f"  Summary length: {len(summary_markdown)} chars")

        log("INFO", "[3/6] Ensuring podcast agent exists...")
        cdf_helper = CDFHelper(client)
        agent_id = ensure_podcast_agent(cdf_helper, podcast_agent_id, podcast_instructions)
        log("INFO", "Podcast agent ready")

        log("INFO", "[4/6] Generating podcast script...")
        script = generate_podcast_script(cdf_helper, agent_id, summary_markdown)
        log("INFO", f"  Script length: {len(script)} chars")

        result: dict = {
            "success": True,
            "script": script,
            "source_summary_id": source_summary_id,
        }

        audio_bytes: bytes | None = None
        if do_audio:
            log("INFO", "[5/6] Generating audio...")
            try:
                audio_bytes = generate_audio(script, voice=voice, speed=speed)
                if audio_bytes:
                    log("INFO", f"  Audio size: {len(audio_bytes)} bytes ({get_audio_mime_type()})")
                    result["audio_generated"] = True
                    result["audio_size_bytes"] = len(audio_bytes)
                else:
                    log("INFO", "  Audio generation returned no data")
                    result["audio_generated"] = False
                    result["audio_error"] = "TTS engine returned no audio"
            except Exception as e:
                log("ERROR", "  Audio generation failed", include_traceback=True)
                result["audio_generated"] = False
                result["audio_error"] = str(e)
        else:
            log("INFO", "[5/6] Audio generation skipped (generate_audio=False)")
            result["audio_generated"] = False

        if do_save:
            log("INFO", "[6/6] Saving podcast to CDF...")
            try:
                cdf_result = save_podcast_to_cdf(
                    client,
                    PodcastSaveRequest(
                        script=script,
                        audio_bytes=audio_bytes,
                        start_date=start_date,
                        end_date=end_date,
                        fusion_domain=fusion_domain,
                        source_summary_id=source_summary_id,
                    ),
                )
                result["cdf_result"] = cdf_result
                log("INFO", "Podcast saved to CDF")
            except Exception as e:
                log("ERROR", "  Error saving to CDF", include_traceback=True)
                result["cdf_save_error"] = str(e)
        else:
            log("INFO", "[6/6] CDF save skipped (save_to_cdf=False)")

        errors: list[str] = []
        if "audio_error" in result:
            errors.append(f"Audio generation failed: {result['audio_error']}")
        if "cdf_save_error" in result:
            errors.append(f"Failed to save podcast to CDF: {result['cdf_save_error']}")
        if errors:
            result["success"] = False
            result["error"] = "; ".join(errors)

        log("INFO", "Podcast generation — complete")
        return result

    except Exception as e:
        log("ERROR", "FATAL ERROR", include_traceback=True)
        return {"success": False, "error": str(e)}
