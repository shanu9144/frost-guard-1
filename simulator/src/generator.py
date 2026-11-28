"""Scenario scheduling and deterministic event generation.

The generator owns a single seeded :class:`random.Random` instance, so a given
``RANDOM_SEED`` reproduces the same scenario/vehicle assignment every run. It
selects scenarios according to ``SCENARIO_SELECTION`` (weighted, random or
sequential) and yields the flattened event stream in emission order.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Dict, Iterator, List, Optional

from .config import Config
from .models import TelemetryEvent
from .scenarios import (
    ALL_SCENARIOS,
    SCENARIO_BASE_EPOCH,
    build_scenario,
    event_count_for,
)


@dataclass
class PlannedSeries:
    """A single scenario scheduled for a specific vehicle."""

    scenario: str
    vehicle_id: str
    events: List[TelemetryEvent]


class ScenarioGenerator:
    """Deterministic generator of telemetry scenarios."""

    def __init__(self, config: Config, rng: Optional[random.Random] = None):
        self.config = config
        self.rng = rng if rng is not None else random.Random(config.random_seed)
        self._sequential_index = 0

    # -- scenario selection -------------------------------------------------
    def _weighted_choice(self) -> str:
        names = ALL_SCENARIOS
        weights = [max(0.0, float(self.config.scenario_weights.get(n, 1.0))) for n in names]
        if sum(weights) <= 0:
            return self.rng.choice(names)
        return self.rng.choices(names, weights=weights, k=1)[0]

    def select_scenario(self) -> str:
        """Pick the next scenario according to the configured strategy."""
        mode = self.config.scenario_selection
        if mode == "random":
            return self.rng.choice(ALL_SCENARIOS)
        if mode == "sequential":
            name = ALL_SCENARIOS[self._sequential_index % len(ALL_SCENARIOS)]
            self._sequential_index += 1
            return name
        return self._weighted_choice()

    # -- vehicle / epoch assignment ----------------------------------------
    def _vehicle_id(self, index: int) -> str:
        # Vehicle IDs are stable per round so per-vehicle watermarks advance.
        return f"VEH-{9000 + index}"

    def _epoch_offset(self, round_index: int) -> float:
        # Shift each round forward so timestamps never collide across rounds,
        # while keeping the contract's base epochs for the first round.
        if round_index == 0:
            return 0.0
        span = self.config.scenario_duration_seconds + 60.0
        return span * round_index

    # -- planning ----------------------------------------------------------
    def plan_round(self, round_index: int = 0) -> List[PlannedSeries]:
        """Plan one round: one scenario per configured vehicle."""
        series: List[PlannedSeries] = []
        offset = self._epoch_offset(round_index)
        for index in range(self.config.vehicle_count):
            scenario = self.select_scenario()
            vehicle_id = self._vehicle_id(index)
            base = SCENARIO_BASE_EPOCH[scenario] + offset
            events = build_scenario(
                scenario=scenario,
                vehicle_id=vehicle_id,
                interval=self.config.event_interval_seconds,
                duration=self.config.scenario_duration_seconds,
                thermal_high_c=self.config.thermal_high_threshold_c,
                thermal_critical_c=self.config.thermal_critical_threshold_c,
                allowed_geofence_ids=self.config.allowed_geofence_ids,
                base_epoch=base,
            )
            series.append(PlannedSeries(scenario=scenario, vehicle_id=vehicle_id, events=events))
        return series

    def stream(self, max_rounds: Optional[int] = None) -> Iterator[TelemetryEvent]:
        """Yield every planned event, one round at a time.

        ``max_rounds`` bounds the stream for tests; ``None`` means run until
        the caller stops iterating (bounded by ``LOOP_FOREVER``).
        """
        round_index = 0
        while True:
            if max_rounds is not None and round_index >= max_rounds:
                return
            if not self.config.loop_forever and max_rounds is None:
                # Single pass when looping is disabled.
                max_rounds = 1
            for planned in self.plan_round(round_index):
                for event in planned.events:
                    yield event
            round_index += 1
            if not self.config.loop_forever and round_index >= 1:
                return

    def planned_event_count(self, scenario: str) -> int:
        """Expose event count for a scenario (used by tests/telemetry)."""
        return event_count_for(
            scenario,
            self.config.scenario_duration_seconds,
            self.config.event_interval_seconds,
        )
