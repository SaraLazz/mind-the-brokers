"""Shared timing and validation for retained welcomes and status messages."""
import math
import time

WELCOME_INTERVAL = 5.0
PUBLISHER_TIMEOUT = 20.0
DISCOVERY_WAIT = 2.0
CLOCK_TOLERANCE = 2.0


def fresh_welcome(data, token, own_id=None, now=None, timeout=None):
    now = time.time() if now is None else now
    timeout = PUBLISHER_TIMEOUT if timeout is None else timeout
    issued = data.get("issued_at")
    sequence = data.get("sequence")
    return (
        data.get("type") == "CMD"
        and data.get("token") == token
        and isinstance(data.get("controller_session"), str)
        and bool(data["controller_session"])
        and isinstance(sequence, int) and not isinstance(sequence, bool) and sequence > 0
        and isinstance(issued, (int, float)) and math.isfinite(issued)
        and -CLOCK_TOLERANCE <= now - issued < timeout
        and isinstance(data.get("publisher_id"), str)
        and bool(data["publisher_id"])
        and data["publisher_id"] != own_id
        and isinstance(data.get("status_base_string"), str)
        and len(data["status_base_string"]) >= 2
    )


def newer_welcome(data, previous):
    if previous is None:
        return True
    return data["issued_at"] > previous["issued_at"] and (
        data["controller_session"] != previous["controller_session"]
        or data["sequence"] > previous["sequence"]
    )


def fresh_status(data, token, session, now=None, timeout=None):
    now = time.time() if now is None else now
    timeout = PUBLISHER_TIMEOUT if timeout is None else timeout
    issued = data.get("issued_at")
    return (
        data.get("type") in ("CMD_ACK", "SYNC_ACK", "status")
        and data.get("token") == token
        and data.get("controller_session") == session
        and isinstance(data.get("subscriber_id"), str) and bool(data["subscriber_id"])
        and isinstance(issued, (int, float)) and math.isfinite(issued)
        and -CLOCK_TOLERANCE <= now - issued < timeout
    )
