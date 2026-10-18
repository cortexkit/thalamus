"""Classify one Pi provider step using captured wire bytes, not the hook's check result."""

import hashlib
import re


REFUSAL_REASONS = frozenset({
    "system_prompt_not_prepared", "system_prompt_mismatch", "system_prompt_unavailable",
    "system_prompt_prepare_failed", "system_prompt_check_failed",
    "magic_context_invalid_system_prompt", "deadline",
})


def check_managed_system(provider_body, prepared_digest, refusal=None):
    """Return managed, refused with evidence, or unmanaged for exactly one recorded step.

    Pass None for the body only after the probe has waited for the turn to settle and
    established that this step sent zero requests. Refusal must be this step's parsed
    THALAMUS diagnostic, not a stale stderr match from an earlier turn.
    """
    if provider_body is None:
        if (isinstance(refusal, dict)
                and refusal.get("code") == "THALAMUS_MODEL_SEND_REFUSED"
                and refusal.get("reason") in REFUSAL_REASONS
                and refusal.get("hook") in {"pi.before_agent_start", "pi.before_provider_request"}):
            return {"status": "refused", "evidence": dict(refusal)}
        return {"status": "unmanaged", "reason": "missing_request_without_refusal"}
    if not isinstance(prepared_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", prepared_digest):
        return {"status": "unmanaged", "reason": "missing_prepared_digest"}
    messages = provider_body.get("messages") if isinstance(provider_body, dict) else None
    if not isinstance(messages, list):
        return {"status": "unmanaged", "reason": "unreadable_provider_system"}
    texts = []
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in {"system", "developer"}:
            continue
        content = message.get("content")
        if isinstance(content, str):
            texts.append(content)
        elif isinstance(content, list):
            for part in content:
                if not isinstance(part, dict) or part.get("type") != "text" or not isinstance(part.get("text"), str):
                    return {"status": "unmanaged", "reason": "unreadable_provider_system"}
                texts.append(part["text"])
        elif content is not None:
            return {"status": "unmanaged", "reason": "unreadable_provider_system"}
    if len(texts) != 1:
        return {"status": "unmanaged", "reason": "ambiguous_provider_system"}
    actual = hashlib.sha256(texts[0].encode("utf-8")).hexdigest()
    return {
        "status": "managed" if actual == prepared_digest else "unmanaged",
        "expected_digest": prepared_digest,
        "actual_digest": actual,
    }
