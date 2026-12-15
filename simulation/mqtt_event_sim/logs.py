"""Audit observational logs and extract only unambiguously identified timings."""
from collections import Counter, defaultdict
import json
import math
from pathlib import Path

from .metrics import describe
from .timing import DELAYS


PAIRS = {
    "connect": ("connect_start", "connect_ready"),
    "subscribe_ack": ("subscribe_send", "subscribe_ack"),
    "unsubscribe_ack": ("unsubscribe_send", "unsubscribe_ack"),
    "publish_ack": ("publish_send", "publish_ack"),
    "message_check": ("message_received", "message_checked"),
    "origin_build": ("welcome_build_start", "welcome_build_end"),
    "forward_queue": ("forward_enqueued", "forward_started"),
    "forward_prepare": ("forward_started", "publish_requested"),
}


def finite_time(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def audit_logs(paths):
    counts, issues = Counter(), Counter()
    samples, composites = defaultdict(list), defaultdict(list)
    canonical = defaultdict(lambda: defaultdict(list))
    publications, received, starts, run_origins, subscriptions, prepares = defaultdict(list), [], [], defaultdict(list), defaultdict(list), defaultdict(list)
    provenance = []
    legacy_files = 0
    for path in paths:
        path = Path(path)
        provenance.append(str(path.resolve()))
        previous_ack, previous_rejected, previous_unsub, attempt = {}, {}, {}, {}
        with path.open() as stream:
            saw_legacy = False
            for line in stream:
                try:
                    row = json.loads(line)
                except (ValueError, TypeError):
                    issues["malformed_json"] += 1
                    continue
                if not isinstance(row, dict):
                    issues["non_object_record"] += 1
                    continue
                event = row.get("event", row.get("kind"))
                if not isinstance(event, str):
                    issues["missing_event"] += 1
                    continue
                counts[event] += 1
                if "kind" in row and "event" not in row:
                    saw_legacy = True
                    at = row.get("elapsed")
                    if not finite_time(at):
                        issues["missing_legacy_elapsed"] += 1
                        continue
                    key = (row.get("broker"), row.get("topic"))
                    if event == "topic_attempt":
                        attempt[key] = at
                        # The next-topic gap is a composite local interval, not network RTT.
                        if previous_unsub:
                            last = max(previous_unsub.values())
                            if at >= last:
                                composites["UNSUBACK_to_next_topic_attempt"].append(at-last)
                            previous_unsub.clear()
                    elif event == "subscribe_ack":
                        previous_ack[key] = at
                        if key in attempt and at >= attempt[key]:
                            composites["topic_attempt_to_SUBACK"].append(at-attempt[key])
                    elif event == "topic_rejected":
                        previous_rejected[key] = at
                        if row.get("reason") == "no_message" and key in previous_ack and at >= previous_ack[key]:
                            composites["SUBACK_to_no_message_rejection"].append(at-previous_ack[key])
                    elif event == "unsubscribe_ack":
                        previous_unsub[key] = at
                        if key in previous_rejected and at >= previous_rejected[key]:
                            composites["rejection_to_UNSUBACK"].append(at-previous_rejected[key])
                    continue

                run, node = row.get("run_id"), row.get("node")
                operation = row.get("operation_id")
                if not run:
                    issues["missing_run_id"] += 1
                    continue
                if operation is not None and node is not None:
                    canonical[(run, node, operation)][event].append(row)
                if event == "run_origin":
                    run_origins[run].append(row)
                if event in ("discovery_start", "origin_ready"):
                    starts.append(row)
                if event == "subscribe_send" and operation is not None:
                    subscriptions[(run, node, operation)].append(row)
                if event in ("topic_prepare_start", "topic_prepare_end") and operation is not None:
                    prepares[(run, node, operation)].append(row)
                if event == "publish_send" and row.get("publication_id"):
                    publications[(run, str(row.get("broker")), row["publication_id"])].append(row)
                if event == "message_received":
                    received.append(row)
        legacy_files += int(saw_legacy)

    def delta(start, end, clock, issue="invalid_duration"):
        a, b = start.get(clock), end.get(clock)
        if not finite_time(a) or not finite_time(b) or b < a:
            issues[issue] += 1
            return None
        return b-a

    for events in canonical.values():
        for key, (start, end) in PAIRS.items():
            if start not in events or end not in events:
                continue
            if len(events[start]) != 1 or len(events[end]) != 1:
                issues["ambiguous_operation_pair"] += 1
                continue
            value = delta(events[start][0], events[end][0], "t_mono")
            if value is not None:
                samples[key].append(value)

    for records in prepares.values():
        a = [r for r in records if r["event"] == "topic_prepare_start"]
        b = [r for r in records if r["event"] == "topic_prepare_end"]
        if len(a) == len(b) == 1:
            key = "first_topic_prepare" if a[0].get("phase") == "first" else "next_topic_prepare" if a[0].get("phase") == "next" else None
            if key:
                value = delta(a[0], b[0], "t_mono")
                if value is not None:
                    samples[key].append(value)
            else:
                issues["missing_topic_prepare_phase"] += 1

    def comparable(a, b):
        ok = bool(a.get("clock_domain")) and a.get("clock_domain") == b.get("clock_domain")
        if not ok:
            issues["missing_or_different_clock_domain"] += 1
        return ok

    for row in starts:
        origins = run_origins.get(row["run_id"], [])
        if len(origins) == 1 and comparable(origins[0], row):
            value = delta(origins[0], row, "t_wall")
            if value is not None:
                samples["client_start" if row["event"] == "discovery_start" else "origin_start"].append(value)

    retained_seen = set()
    for row in received:
        if row.get("retained") is True:
            key = (row["run_id"], row.get("node"), row.get("subscription_id"))
            subs = subscriptions.get(key, [])
            if len(subs) == 1 and key not in retained_seen:
                value = delta(subs[0], row, "t_mono")
                if value is not None:
                    samples["retained_delivery"].append(value)
                    retained_seen.add(key)
        elif row.get("retained") is False:
            key = (row["run_id"], str(row.get("broker")), row.get("publication_id"))
            pubs = publications.get(key, [])
            if len(pubs) == 1 and comparable(pubs[0], row):
                value = delta(pubs[0], row, "t_wall", "negative_or_invalid_delivery_time")
                if value is not None:
                    samples["live_delivery"].append(value)
            elif len(pubs)>1:
                issues["ambiguous_publication_match"] += 1

    available = {k: v for k, v in samples.items() if v}
    missing = sorted(set(DELAYS)-set(available))
    report = {"files": len(provenance), "legacy_files": legacy_files, "events": dict(counts),
              "issues": dict(issues), "measured_delays": {k: describe(v) for k,v in available.items()},
              "missing_delays": missing, "complete_timing_profile": not missing,
              "legacy_composites_not_atomic_timings": {k: describe(v) for k,v in composites.items()},
              "input_files": provenance,
              "note": "Completeness does not establish representativeness, independence, clock accuracy, or failure probabilities."}
    profile = {"name": "observed-inputs", "status": "empirical" if not missing else "partial",
               "delays": {k: {"samples": v, "provenance": "measured_canonical_log_pairs"} for k,v in available.items()}}
    return report, profile
