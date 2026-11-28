"""Telemetry event model.

Produces dicts that are byte-compatible with ``TelemetryEvent.from_dict`` as
documented in ``TELEMETRY_CONTRACT.md``:

* ``event_id`` (str, unique), ``vehicle_id`` (str), ``sequence`` (int >= 0),
  ``timestamp`` (float epoch seconds > 0) are always present.
* Optional rule-affecting fields (``temperature_c``, ``door_open``,
  ``movement``, ``movement_authorized``, ``geofence_id``) are emitted only
  when a value is supplied, so absent fields fall back to the pipeline's
  defaults rather than being sent as ``null``.
* Extra descriptive fields (``ignition_on``, ``rpm``, ``gps_lat``, ``gps_lon``,
  ``speed_kmh``, ``odometer_km``) are additive: the contract states unknown
  fields are ignored and preserved in ``raw``, so they never break validation
  while letting the integrity-anomaly scenario express impossible GPS
  movement and ignition/RPM inconsistencies.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass
class TelemetryEvent:
    """A single telemetry record ready to be JSON-serialised."""

    event_id: str
    vehicle_id: str
    sequence: int
    timestamp: float
    container_id: Optional[str] = None
    temperature_c: Optional[float] = None
    door_open: Optional[bool] = None
    movement: Optional[bool] = None
    movement_authorized: Optional[bool] = None
    geofence_id: Optional[str] = None
    event_type: str = "telemetry"
    # Additive descriptive fields (not part of the required contract).
    ignition_on: Optional[bool] = None
    rpm: Optional[int] = None
    gps_lat: Optional[float] = None
    gps_lon: Optional[float] = None
    speed_kmh: Optional[float] = None
    odometer_km: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        """Return a JSON-serialisable dict, omitting unset optional fields."""
        payload: Dict[str, Any] = {
            "event_id": str(self.event_id),
            "vehicle_id": str(self.vehicle_id),
            "sequence": int(self.sequence),
            "timestamp": float(self.timestamp),
            "event_type": self.event_type,
        }
        optional = {
            "container_id": self.container_id,
            "temperature_c": self.temperature_c,
            "door_open": self.door_open,
            "movement": self.movement,
            "movement_authorized": self.movement_authorized,
            "geofence_id": self.geofence_id,
            "ignition_on": self.ignition_on,
            "rpm": self.rpm,
            "gps_lat": self.gps_lat,
            "gps_lon": self.gps_lon,
            "speed_kmh": self.speed_kmh,
            "odometer_km": self.odometer_km,
        }
        for key, value in optional.items():
            if value is not None:
                payload[key] = value
        return payload
