"""Explicit timing inputs. No fitted distribution or silent fallback."""
import json
import math
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path


DELAYS = (
    "client_start", "origin_start", "first_topic_prepare", "next_topic_prepare",
    "connect", "subscribe_ack", "unsubscribe_ack", "publish_ack",
    "retained_delivery", "live_delivery", "message_check",
    "origin_build", "forward_queue", "forward_prepare",
)

SIMPLIFIED_EMPIRICAL_DELAYS = (
    "connect", "subscribe_ack", "unsubscribe_ack", "publish_ack",
    "retained_delivery", "live_delivery", "forward_queue",
)
SIMPLIFIED_ZERO_DELAYS = (
    "origin_start", "first_topic_prepare", "next_topic_prepare",
    "message_check", "origin_build", "forward_prepare",
)


@dataclass(frozen=True, slots=True)
class Distribution:
    samples: tuple
    provenance: str
    uniform: tuple | None = None

    @classmethod
    def parse(cls, value):
        if not isinstance(value, dict) or not isinstance(value.get("provenance"), str) or not value["provenance"]:
            raise ValueError("Each delay needs an explicit provenance")
        if sum(key in value for key in ("constant", "samples", "uniform")) != 1:
            raise ValueError("Supply exactly one of constant, samples or uniform")
        if "uniform" in value:
            bounds = value["uniform"]
            if (not isinstance(bounds, (list, tuple)) or len(bounds) != 2
                    or any(isinstance(x, bool) or not isinstance(x, (int, float))
                           or not math.isfinite(x) or x < 0 for x in bounds)
                    or bounds[0] > bounds[1]):
                raise ValueError("Uniform bounds must be finite, nonnegative and ordered")
            return cls((), value["provenance"], tuple(float(x) for x in bounds))
        samples = (value["constant"],) if "constant" in value else tuple(value["samples"])
        if not samples or any(isinstance(x, bool) or not isinstance(x, (int, float))
                              or not math.isfinite(x) or x < 0 for x in samples):
            raise ValueError("Delay samples must be finite nonnegative numbers")
        return cls(tuple(float(x) for x in samples), value["provenance"])

    def draw(self, rng):
        if self.uniform is not None:
            return rng.uniform(*self.uniform)
        return self.samples[0] if len(self.samples) == 1 else rng.choice(self.samples)


class TimingProfile:
    def __init__(self, data):
        if not isinstance(data, dict):
            raise ValueError("Timing profile must be a JSON object")
        self.name = data.get("name", "unnamed")
        self.notes = data.get("notes", [])
        if not isinstance(self.notes,list) or any(not isinstance(n,str) for n in self.notes):
            raise ValueError("Timing notes must be a list of strings")
        self.status = data.get("status")
        if self.status not in ("synthetic", "empirical", "mixed"):
            raise ValueError("Timing status must be synthetic, empirical, or mixed")
        defaults = data.get("delays", {})
        if set(defaults) != set(DELAYS):
            raise ValueError(f"Timing keys: missing={set(DELAYS)-set(defaults)}, unknown={set(defaults)-set(DELAYS)}")
        self.delays = {key: Distribution.parse(value) for key, value in defaults.items()}
        self.overrides = {}
        for broker, values in data.get("brokers", {}).items():
            if set(values) - set(DELAYS):
                raise ValueError(f"Unknown broker timing keys: {set(values)-set(DELAYS)}")
            self.overrides[str(broker)] = {key: Distribution.parse(value) for key, value in values.items()}
        if self.status == "empirical" and any(d.provenance.startswith("synthetic")
                for d in [*self.delays.values(), *(d for b in self.overrides.values() for d in b.values())]):
            raise ValueError("An empirical profile cannot contain synthetic inputs")

    @classmethod
    def load(cls, path):
        return cls(json.loads(Path(path).read_text()))

    def draw(self, key, rng, broker=None):
        distribution = self.overrides.get(str(broker), {}).get(key, self.delays[key])
        return distribution.draw(rng)

    def describe(self):
        def describe(d):
            if d.uniform is not None:
                return {"distribution": "uniform", "minimum": d.uniform[0],
                        "maximum": d.uniform[1], "provenance": d.provenance}
            return {"samples": len(d.samples), "minimum": min(d.samples),
                    "maximum": max(d.samples), "provenance": d.provenance}
        result = {"name": self.name, "status": self.status,
                "delays": {k: describe(v) for k, v in self.delays.items()},
                "brokers": {b: {k: describe(v) for k, v in ds.items()} for b, ds in self.overrides.items()}}
        if self.notes:
            result['notes']=self.notes
        return result


def simplified_overlay_profile(data):
    """Retain MQTT latencies and the relay queue; make omitted phases explicit."""
    TimingProfile(data)
    profile = deepcopy(data)
    profile.update(name="Simplified overlay: MQTT latencies, relay queue and U(0,10) starts",
                   status="mixed",
                   empirical_delays=list(SIMPLIFIED_EMPIRICAL_DELAYS),
                   instantaneous_delays=list(SIMPLIFIED_ZERO_DELAYS))
    profile["delays"]["client_start"] = {
        "uniform": [0.0, 10.0],
        "provenance": "synthetic_assumption: one independent U(0,10 seconds) discovery start per client"}
    for key in SIMPLIFIED_ZERO_DELAYS:
        profile["delays"][key] = {
            "constant": 0.0,
            "provenance": f"synthetic_assumption: {key} is instantaneous in the simplified model"}
    # A measured broker override must not reactivate a phase omitted globally.
    profile["brokers"] = {
        broker: {key: value for key, value in values.items()
                 if key in SIMPLIFIED_EMPIRICAL_DELAYS}
        for broker, values in profile.get("brokers", {}).items()}
    profile["notes"] = [
        "Only MQTT-operation latencies, retained/live delivery and forward_queue retain overlay samples.",
        "Client starts are independent U(0,10) draws relative to the common simulation origin, applied once.",
        "The C&C is ready at t=0; first/next topic preparation, message checking, welcome construction and relay preparation are instantaneous.",
        "Measured broker overrides for omitted phases are removed; their effective delays are zero at every broker.",
        "Overlay samples are application-level observations and may include broker processing and host scheduling; they are not pure propagation measurements.",
        "No CONNECT is included in sampled subscription, publication or live-delivery durations.",
        "forward_queue starts at application acceptance, used as the enqueue proxy.",
        "Successful observable operations only; failure probabilities and broker availability are not fitted.",
        "Independent marginal resampling does not preserve temporal or cross-client correlation.",
        "All empirical samples come from the overlay; no 10000-broker benchmark timings are used.",
    ]
    TimingProfile(profile)
    return profile
