"""Scenario definitions for the FrostGuard telemetry simulator.

Each scenario yields a list of :class:`TelemetryEvent` objects for a single
vehicle series. Timestamps start at a per-scenario base epoch and advance by
the configured event interval, so a scenario's duration
(``last_timestamp - first_timestamp``) is ``interval * (n_events - 1)``.

Durations are chosen to satisfy the correlator thresholds documented in
``TELEMETRY_CONTRACT.md`` §6:

* Thermal escalation needs >= 3 readings >= 60 s apart (high -> critical).
* Incident recovery needs a severe reading followed by a later nominal one.
* Combined security + thermal incident is a single high-severity event.
* The integrity anomaly emits impossible GPS movement and ignition/RPM
  inconsistencies, plus a duplicate and an out-of-order event.

The number of events per scenario is derived from the configured interval and
duration so the same scenario honours a user-supplied cadence.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Callable, Dict, List

from .models import TelemetryEvent

# Reference IDs from the fixtures (keeps output diff-comparable).
VEHICLE_CONTAINERS: Dict[str, str] = {
    "normal_transit": "CNT-A01",
    "authorized_delivery": "CNT-B02",
    "unauthorized_movement": "CNT-C03",
    "suspicious_cargo_access": "CNT-D04",
    "refrigeration_failure": "CNT-E05",
    "combined_incident": "CNT-F06",
    "incident_recovery": "CNT-G07",
    "telemetry_integrity_anomaly": "CNT-H08",
}

# Base epochs used by the fixtures, 1000 s apart per scenario.
SCENARIO_BASE_EPOCH: Dict[str, float] = {
    "normal_transit": 1700000000.0,
    "authorized_delivery": 1700001000.0,
    "unauthorized_movement": 1700002000.0,
    "suspicious_cargo_access": 1700003000.0,
    "refrigeration_failure": 1700004000.0,
    "combined_incident": 1700005000.0,
    "incident_recovery": 1700006000.0,
    "telemetry_integrity_anomaly": 1700007000.0,
}

#: Number of nominal readings a scenario needs to demonstrate its behaviour,
#: independent of cadence. Actual event count = max(this, floor(duration/interval)+1).
_MIN_EVENTS: Dict[str, int] = {
    "normal_transit": 2,
    "authorized_delivery": 1,
    "unauthorized_movement": 1,
    "suspicious_cargo_access": 1,
    "refrigeration_failure": 3,
    "combined_incident": 1,
    "incident_recovery": 2,
    "telemetry_integrity_anomaly": 4,
}

ALL_SCENARIOS: List[str] = list(SCENARIO_BASE_EPOCH.keys())


@dataclass
class ScenarioContext:
    """Everything a scenario builder needs to emit its events."""

    vehicle_id: str
    container_id: str
    base_epoch: float
    interval: float
    event_count: int
    thermal_high_c: float
    thermal_critical_c: float
    allowed_geofence_ids: List[str]

    def timestamps(self) -> List[float]:
        return [self.base_epoch + i * self.interval for i in range(self.event_count)]

    def _evt(self, index: int, **kwargs) -> TelemetryEvent:
        ts = self.base_epoch + index * self.interval
        return TelemetryEvent(
            event_id=f"sim-{self.vehicle_id}-{int(ts)}",
            vehicle_id=self.vehicle_id,
            sequence=index,
            timestamp=ts,
            container_id=self.container_id,
            **kwargs,
        )


def event_count_for(scenario: str, duration: float, interval: float) -> int:
    """Derive the number of events from the configured duration and interval."""
    if interval <= 0:
        raise ValueError("interval must be > 0")
    span_events = int(math.floor(duration / interval)) + 1
    return max(_MIN_EVENTS.get(scenario, 2), span_events, 1)


# ---------------------------------------------------------------------------
# Scenario builders
# ---------------------------------------------------------------------------

def _normal_transit(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """All readings nominal: authorized movement inside an allowed geofence."""
    geofence = ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None
    events = []
    for i in range(ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=2.5 + i * 0.1,
                door_open=False,
                movement=True,
                movement_authorized=True,
                geofence_id=geofence,
                ignition_on=True,
                rpm=1500 + i * 10,
                gps_lat=12.9716 + i * 0.001,
                gps_lon=77.5946 + i * 0.001,
                speed_kmh=48.0,
                odometer_km=1000.0 + i * 0.8,
            )
        )
    return events


def _authorized_delivery(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Door open while stationary and authorized -> SUSPICIOUS_CARGO_ACCESS @ MEDIUM."""
    dock = "GF-DELIVERY-DOCK" if "GF-DELIVERY-DOCK" in ctx.allowed_geofence_ids else (
        ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None
    )
    events = []
    for i in range(ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=3.0,
                door_open=True,
                movement=False,
                movement_authorized=True,
                geofence_id=dock,
                ignition_on=False,
                rpm=0,
                gps_lat=12.9800,
                gps_lon=77.6000,
                speed_kmh=0.0,
                odometer_km=1005.0,
            )
        )
    return events


def _unauthorized_movement(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Movement without authorization -> UNAUTHORIZED_VEHICLE_MOVEMENT @ HIGH."""
    events = []
    for i in range(ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=4.0,
                door_open=False,
                movement=True,
                movement_authorized=False,
                geofence_id="GF-UNKNOWN",
                ignition_on=True,
                rpm=2200 + i * 50,
                gps_lat=12.9900 + i * 0.002,
                gps_lon=77.6100 + i * 0.002,
                speed_kmh=72.0,
                odometer_km=1010.0 + i * 1.2,
            )
        )
    return events


def _suspicious_cargo_access(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Door open + unauthorized movement outside geofence -> CRITICAL."""
    events = []
    for i in range(ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=5.0,
                door_open=True,
                movement=True,
                movement_authorized=False,
                geofence_id="GF-UNKNOWN",
                ignition_on=True,
                rpm=1800,
                gps_lat=13.0100 + i * 0.002,
                gps_lon=77.6300 + i * 0.002,
                speed_kmh=35.0,
                odometer_km=1020.0 + i * 0.6,
            )
        )
    return events


def _refrigeration_failure(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Temperature escalates from nominal, past high, then past critical.

    Uses at least 3 readings spaced by the interval so the correlator observes
    high -> critical escalation (contract §6.4).
    """
    high = ctx.thermal_high_c
    critical = ctx.thermal_critical_c
    # Three anchor points: below high, between high and critical, at/above critical.
    anchors = [
        max(high - 5.0, -50.0),
        high + max((critical - high) * 0.6, 1.0),
        critical + 2.4,
    ]
    events = []
    for i in range(ctx.event_count):
        idx = min(i, len(anchors) - 1)
        temp = anchors[idx]
        if i >= len(anchors):
            temp = anchors[-1] + 0.2 * (i - len(anchors) + 1)
        events.append(
            ctx._evt(
                i,
                temperature_c=round(temp, 2),
                door_open=False,
                movement=True,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=True,
                rpm=1600,
                gps_lat=12.9500 + i * 0.001,
                gps_lon=77.5800 + i * 0.001,
                speed_kmh=60.0,
                odometer_km=1030.0 + i * 1.0,
            )
        )
    return events


def _combined_incident(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Thermal breach + cargo access + unauthorized movement -> all incidents, CRITICAL."""
    events = []
    for i in range(ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=round(ctx.thermal_critical_c + 2.4, 2),
                door_open=True,
                movement=True,
                movement_authorized=False,
                geofence_id="GF-UNKNOWN",
                ignition_on=True,
                rpm=2600,
                gps_lat=13.0300 + i * 0.003,
                gps_lon=77.6500 + i * 0.003,
                speed_kmh=80.0,
                odometer_km=1040.0 + i * 1.5,
            )
        )
    return events


def _incident_recovery(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Severe reading followed by a fully nominal one -> recovery marker.

    The gap between the two events is the greater of the configured interval
    and the recovery cooldown, so the correlator actually closes the incident.
    """
    events = []
    first = ctx._evt(
        0,
        temperature_c=round(ctx.thermal_critical_c + 1.0, 2),
        door_open=True,
        movement=True,
        movement_authorized=False,
        geofence_id="GF-UNKNOWN",
        ignition_on=True,
        rpm=2400,
        gps_lat=13.0500,
        gps_lon=77.6700,
        speed_kmh=65.0,
        odometer_km=1050.0,
    )
    events.append(first)
    for i in range(1, ctx.event_count):
        events.append(
            ctx._evt(
                i,
                temperature_c=3.5,
                door_open=False,
                movement=False,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=False,
                rpm=0,
                gps_lat=13.0500,
                gps_lon=77.6700,
                speed_kmh=0.0,
                odometer_km=1050.0,
            )
        )
    return events


def _telemetry_integrity_anomaly(ctx: ScenarioContext) -> List[TelemetryEvent]:
    """Impossible GPS movement and ignition/RPM inconsistencies.

    * GPS jumps hundreds of kilometres between consecutive readings (implied
      speed far above any physical limit) while the odometer barely moves.
    * The vehicle reports movement at speed while ``ignition_on`` is false and
      ``rpm`` is 0, then reports a high RPM while stationary.
    * A duplicate ``event_id`` and an out-of-order (regressed) sequence are
      emitted so the correlator's dedupe / ordering paths are exercised.
    """
    ts = ctx.timestamps()
    events: List[TelemetryEvent] = []

    # 1) Impossible GPS movement: ~500 km jump in one interval, odometer flat.
    events.append(
        ctx._evt(
            0,
            temperature_c=4.0,
            door_open=False,
            movement=True,
            movement_authorized=True,
            geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
            ignition_on=True,
            rpm=1700,
            gps_lat=12.9716,
            gps_lon=77.5946,
            speed_kmh=50.0,
            odometer_km=1060.0,
        )
    )
    if ctx.event_count > 1:
        events.append(
            ctx._evt(
                1,
                temperature_c=4.1,
                door_open=False,
                movement=True,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=True,
                rpm=1750,
                # ~500 km north-east in one interval -> physically impossible.
                gps_lat=17.3850,
                gps_lon=78.4867,
                speed_kmh=55.0,
                odometer_km=1060.1,
            )
        )

    # 2) Ignition/RPM inconsistencies (movement with ignition off, RPM while stationary).
    if ctx.event_count > 2:
        events.append(
            ctx._evt(
                2,
                temperature_c=4.2,
                door_open=False,
                movement=True,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=False,   # moving at speed with ignition off
                rpm=0,               # zero RPM while "moving"
                gps_lat=17.3850,
                gps_lon=78.4867,
                speed_kmh=68.0,
                odometer_km=1061.0,
            )
        )
    if ctx.event_count > 3:
        events.append(
            ctx._evt(
                3,
                temperature_c=4.3,
                door_open=False,
                movement=False,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=True,
                rpm=3000,            # high RPM while stationary
                gps_lat=17.3850,
                gps_lon=78.4867,
                speed_kmh=0.0,
                odometer_km=1061.0,
            )
        )

    # 3) Duplicate event_id (same as the first event) -> must be suppressed.
    dup = TelemetryEvent(
        event_id=events[0].event_id,
        vehicle_id=ctx.vehicle_id,
        sequence=events[0].sequence,
        timestamp=ts[0] if ts else ctx.base_epoch,
        container_id=ctx.container_id,
        temperature_c=4.0,
        door_open=False,
        movement=True,
        movement_authorized=True,
        geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
        ignition_on=True,
        rpm=1700,
        gps_lat=12.9716,
        gps_lon=77.5946,
        speed_kmh=50.0,
        odometer_km=1060.0,
    )
    events.append(dup)

    # 4) Out-of-order event: regressed sequence and earlier timestamp.
    if ctx.event_count > 1:
        events.append(
            TelemetryEvent(
                event_id=f"sim-{ctx.vehicle_id}-ooo-{int(ctx.base_epoch)}",
                vehicle_id=ctx.vehicle_id,
                sequence=0,
                timestamp=ctx.base_epoch - ctx.interval,
                container_id=ctx.container_id,
                temperature_c=4.05,
                door_open=False,
                movement=True,
                movement_authorized=True,
                geofence_id=(ctx.allowed_geofence_ids[0] if ctx.allowed_geofence_ids else None),
                ignition_on=True,
                rpm=1690,
                gps_lat=12.9716,
                gps_lon=77.5946,
                speed_kmh=49.0,
                odometer_km=1059.9,
            )
        )

    return events


SCENARIO_BUILDERS: Dict[str, Callable[[ScenarioContext], List[TelemetryEvent]]] = {
    "normal_transit": _normal_transit,
    "authorized_delivery": _authorized_delivery,
    "unauthorized_movement": _unauthorized_movement,
    "suspicious_cargo_access": _suspicious_cargo_access,
    "refrigeration_failure": _refrigeration_failure,
    "combined_incident": _combined_incident,
    "incident_recovery": _incident_recovery,
    "telemetry_integrity_anomaly": _telemetry_integrity_anomaly,
}


def build_scenario(
    scenario: str,
    vehicle_id: str,
    interval: float,
    duration: float,
    thermal_high_c: float,
    thermal_critical_c: float,
    allowed_geofence_ids: List[str],
    base_epoch: float = None,
) -> List[TelemetryEvent]:
    """Build the event series for ``scenario`` for a single vehicle."""
    if scenario not in SCENARIO_BUILDERS:
        raise KeyError(f"unknown scenario: {scenario}")
    ctx = ScenarioContext(
        vehicle_id=vehicle_id,
        container_id=VEHICLE_CONTAINERS.get(scenario, "CNT-X00"),
        base_epoch=SCENARIO_BASE_EPOCH[scenario] if base_epoch is None else base_epoch,
        interval=interval,
        event_count=event_count_for(scenario, duration, interval),
        thermal_high_c=thermal_high_c,
        thermal_critical_c=thermal_critical_c,
        allowed_geofence_ids=allowed_geofence_ids,
    )
    return SCENARIO_BUILDERS[scenario](ctx)
