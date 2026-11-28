"""Tests for the offline test-data exporter.

The exporter deliberately never touches Kafka, so there is nothing external to
mock there; what *is* external is the filesystem, which is mocked with
``tmp_path``/``monkeypatch`` so no test writes into the project tree.

Run with:  python -m pytest tests/test_export_script.py -v
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

# The script lives in scripts/ (not a package), so load it by path.
_SCRIPT_PATH = os.path.join(ROOT, "scripts", "export_test_events.py")
_spec = importlib.util.spec_from_file_location("export_test_events", _SCRIPT_PATH)
export_test_events = importlib.util.module_from_spec(_spec)
assert _spec and _spec.loader
# Register before executing: @dataclass resolves the module via sys.modules.
sys.modules["export_test_events"] = export_test_events
_spec.loader.exec_module(export_test_events)

from src.scenarios import ALL_SCENARIOS  # noqa: E402

REQUIRED_FIELDS = ("event_id", "vehicle_id", "sequence", "timestamp")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def read_jsonl(path: Path):
    """Parse a JSONL file into a list of dicts."""
    with open(path, "r", encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


# ---------------------------------------------------------------------------
# 1. Generation: happy path
# ---------------------------------------------------------------------------
def test_generate_all_scenarios_covers_every_scenario():
    """Every registered scenario must appear in the export."""
    _, per_scenario = export_test_events.generate_all_scenarios(
        interval=60.0, duration=240
    )
    assert set(per_scenario.keys()) == set(ALL_SCENARIOS)
    assert all(count > 0 for count in per_scenario.values())


def test_generate_all_scenarios_event_total_matches_per_scenario():
    """The flattened stream length must equal the sum of the per-scenario counts."""
    events, per_scenario = export_test_events.generate_all_scenarios(
        interval=60.0, duration=240
    )
    assert len(events) == sum(per_scenario.values())


def test_generated_events_use_production_schema():
    """Each event must carry the four required contract fields, correctly typed."""
    events, _ = export_test_events.generate_all_scenarios(interval=60.0, duration=240)
    for event in events:
        for field in REQUIRED_FIELDS:
            assert field in event, f"missing required field {field}"
        assert isinstance(event["event_id"], str) and event["event_id"]
        assert isinstance(event["vehicle_id"], str) and event["vehicle_id"]
        assert isinstance(event["sequence"], int) and not isinstance(
            event["sequence"], bool
        )
        assert isinstance(event["timestamp"], float) and event["timestamp"] > 0


def test_generated_events_are_json_serialisable():
    """Nothing in the payload may break JSON encoding."""
    events, _ = export_test_events.generate_all_scenarios(interval=60.0, duration=240)
    for event in events:
        assert json.loads(json.dumps(event)) == event


def test_vehicle_ids_are_stable_per_scenario():
    """All events in a scenario series share the same vehicle_id."""
    events, _ = export_test_events.generate_all_scenarios(interval=60.0, duration=240)
    by_vehicle = {}
    for event in events:
        by_vehicle.setdefault(event["vehicle_id"], set()).add(event["event_id"])
    # One vehicle per scenario, so 8 distinct vehicles for 8 scenarios.
    assert len(by_vehicle) == len(ALL_SCENARIOS)


# ---------------------------------------------------------------------------
# 2. Duration / threshold behaviour
# ---------------------------------------------------------------------------
def test_duration_below_correlator_minimum_is_rejected():
    """A duration under the detection minimum must fail loudly."""
    minimum = export_test_events.correlator_min_duration(60.0)
    with pytest.raises(export_test_events.ExportError):
        export_test_events.generate_all_scenarios(interval=60.0, duration=minimum - 1)


def test_duration_at_correlator_minimum_is_accepted():
    """Exactly the minimum duration must be accepted."""
    minimum = export_test_events.correlator_min_duration(60.0)
    events, _ = export_test_events.generate_all_scenarios(
        interval=60.0, duration=minimum
    )
    assert events


def test_non_positive_interval_is_rejected():
    """A zero or negative interval is invalid."""
    with pytest.raises(export_test_events.ExportError):
        export_test_events.generate_all_scenarios(interval=0.0, duration=240)


def test_non_positive_passes_is_rejected():
    """Passes must be >= 1."""
    with pytest.raises(export_test_events.ExportError):
        export_test_events.generate_all_scenarios(interval=60.0, duration=240, passes=0)


def test_multiple_passes_offset_timestamps():
    """A second pass must not reuse the first pass's timestamps."""
    one_pass, _ = export_test_events.generate_all_scenarios(
        interval=60.0, duration=240, passes=1
    )
    two_pass, _ = export_test_events.generate_all_scenarios(
        interval=60.0, duration=240, passes=2
    )
    assert len(two_pass) == len(one_pass) * 2
    first_pass_max = max(e["timestamp"] for e in one_pass)
    second_pass_min = min(e["timestamp"] for e in two_pass[len(one_pass):])
    assert second_pass_min > first_pass_max


# ---------------------------------------------------------------------------
# 3. Scenario-specific expectations
# ---------------------------------------------------------------------------
def test_refrigeration_failure_crosses_high_then_critical():
    """Thermal escalation must actually cross both thresholds."""
    events = export_test_events.generate_scenario_events(
        "refrigeration_failure", "VEH-4001", interval=60.0, duration=240
    )
    temps = [e["temperature_c"] for e in events]
    assert max(temps) >= export_test_events.DEFAULT_THERMAL_CRITICAL_C
    assert min(temps) < export_test_events.DEFAULT_THERMAL_HIGH_C


def test_combined_incident_has_all_security_and_thermal_signals():
    """The combined scenario must trip thermal + cargo + movement signals."""
    events = export_test_events.generate_scenario_events(
        "combined_incident", "VEH-5001", interval=60.0, duration=240
    )
    assert all(e["temperature_c"] >= export_test_events.DEFAULT_THERMAL_CRITICAL_C for e in events)
    assert all(e["door_open"] is True for e in events)
    assert all(e["movement"] is True for e in events)
    assert all(e["movement_authorized"] is False for e in events)


def test_incident_recovery_is_severe_then_nominal():
    """Recovery must start severe and end nominal."""
    events = export_test_events.generate_scenario_events(
        "incident_recovery", "VEH-6001", interval=60.0, duration=240
    )
    assert events[0]["temperature_c"] >= export_test_events.DEFAULT_THERMAL_CRITICAL_C
    assert events[-1]["temperature_c"] < export_test_events.DEFAULT_THERMAL_HIGH_C
    assert events[-1]["door_open"] is False
    assert events[-1]["movement"] is False


def test_integrity_anomaly_contains_duplicate_and_out_of_order():
    """The integrity scenario must exercise dedupe and ordering paths."""
    events = export_test_events.generate_scenario_events(
        "telemetry_integrity_anomaly", "VEH-7001", interval=60.0, duration=240
    )
    event_ids = [e["event_id"] for e in events]
    assert len(event_ids) > len(set(event_ids)), "expected a duplicate event_id"

    timestamps = [e["timestamp"] for e in events]
    assert any(
        timestamps[i] < timestamps[i - 1] for i in range(1, len(timestamps))
    ), "expected an out-of-order timestamp"


def test_unknown_scenario_raises():
    """An unregistered scenario name must surface the underlying KeyError."""
    with pytest.raises(KeyError):
        export_test_events.generate_scenario_events(
            "not_a_scenario", "VEH-0000", interval=60.0, duration=240
        )


# ---------------------------------------------------------------------------
# 4. File writing (filesystem mocked via tmp_path)
# ---------------------------------------------------------------------------
def test_write_jsonl_writes_one_event_per_line(tmp_path):
    """The output must be JSONL with exactly one object per line."""
    events, _ = export_test_events.generate_all_scenarios(interval=60.0, duration=240)
    out = tmp_path / "events.jsonl"
    written = export_test_events.write_jsonl(events, str(out))

    assert written == len(events)
    with open(out, "r", encoding="utf-8") as handle:
        lines = [line for line in handle if line.strip()]
    assert len(lines) == len(events)
    for line in lines:
        assert json.loads(line)


def test_write_jsonl_creates_missing_parent_directory(tmp_path):
    """A nested output path must have its parent directory created."""
    out = tmp_path / "nested" / "deeper" / "events.jsonl"
    count = export_test_events.write_jsonl([{"event_id": "e1"}], str(out))
    assert count == 1
    assert out.exists()


def test_export_end_to_end_offline(tmp_path):
    """The full export must run without Kafka and report real counts."""
    out = tmp_path / "integration_events.jsonl"
    result = export_test_events.export(
        output_path=str(out), interval=60.0, duration=240
    )

    assert os.path.isfile(result.output_path)
    assert result.event_count == len(read_jsonl(out))
    assert result.scenario_count == len(ALL_SCENARIOS)
    assert result.per_scenario["normal_transit"] > 0


def test_export_rejects_inverted_thermal_thresholds(tmp_path):
    """Critical must be greater than high, matching the production config rule."""
    with pytest.raises(export_test_events.ExportError):
        export_test_events.export(
            output_path=str(tmp_path / "x.jsonl"),
            thermal_high_c=12.0,
            thermal_critical_c=8.0,
        )


# ---------------------------------------------------------------------------
# 5. CLI
# ---------------------------------------------------------------------------
def test_cli_writes_file_and_prints_summary(tmp_path, capsys):
    """``main`` must write the file and emit a machine-readable summary."""
    out = tmp_path / "cli_events.jsonl"
    exit_code = export_test_events.main(
        ["--output", str(out), "--interval", "60", "--duration", "240"]
    )
    captured = capsys.readouterr()

    assert exit_code == 0
    summary = json.loads(captured.out)
    assert summary["output_path"] == str(out)
    assert summary["event_count"] > 0
    assert summary["scenario_count"] == len(ALL_SCENARIOS)
    assert out.exists()


def test_cli_rejects_duration_below_minimum(tmp_path, capsys):
    """A too-short duration must exit non-zero with a clear error."""
    exit_code = export_test_events.main(
        ["--output", str(tmp_path / "bad.jsonl"), "--duration", "30"]
    )
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "export failed" in captured.err


def test_cli_rejects_non_positive_interval(tmp_path):
    """argparse must reject a non-positive interval before any work happens."""
    with pytest.raises(SystemExit):
        export_test_events.main(["--output", str(tmp_path / "x.jsonl"), "--interval", "0"])


def test_arg_parser_defaults():
    """Defaults must match the documented correlator-safe values."""
    parser = export_test_events.build_arg_parser()
    args = parser.parse_args([])
    assert args.output == export_test_events.DEFAULT_OUTPUT
    assert args.interval == export_test_events.DEFAULT_INTERVAL_SECONDS
    assert args.duration == export_test_events.DEFAULT_DURATION_SECONDS
    assert args.passes == 1
