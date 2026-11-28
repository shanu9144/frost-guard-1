# VERIFICATION.md — Test Evidence

> Verification results are recorded here **only after actual execution**.
> Counts, failures and exit codes below are copied from real command output.

## Command under test

```bash
cd /home/condense/workspace/simulator
source /home/condense/workspace/.venv/bin/activate
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
```

## Environment

| Item | Value |
|------|-------|
| Python | 3.12.14 |
| pytest | 9.2.0 |
| kafka-python | 2.0.2 |
| Virtualenv | `/home/condense/workspace/.venv` |
| Kafka | **mocked** — no broker or credentials required |

## Results

| Metric | Value |
|--------|-------|
| **Total collected** | 110 |
| **Passed** | 110 |
| **Failed** | 0 |
| **Errors** | 0 |
| **Skipped** | 0 |
| **Duration** | 1.826 s |
| **Exit code** | **0** |
| **JUnit report** | `verification-results.xml` |

### Per-module breakdown

| Module | Tests |
|--------|-------|
| `tests/test_simulator.py` | 34 |
| `tests/test_verification.py` | 76 |
| **Total** | **110** |

## Latest run

- **Status:** ✅ PASS — 110 passed, 0 failed, 0 errors, 0 skipped.
- **Exit code:** 0
- **Command:** `python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml`
- **Working directory:** `/home/condense/workspace/simulator`
- **Kafka:** mocked — no broker or credentials used.

### Failures encountered and fixed

The first run collected 110 tests with **2 failures** (exit code 1). Both were
test-authoring errors, not source bugs:

| Failing test | Cause | Fix |
|--------------|-------|-----|
| `test_duration_controls_event_count[60.0-120-3]` | Test used `SCENARIO_DURATION_SECONDS=120`, which config correctly rejects (detection minimum is 180 s = max(interval×3, cooldown 120)). | Changed the parametrized duration to a valid `180`. |
| `test_longer_duration_yields_at_least_as_many_events` | Same root cause — used an invalid `120` s duration. | Changed the short duration to `180`. |

The config validation was working exactly as intended; the tests were corrected
and the suite re-run to a clean pass.

## Coverage map

| Requirement | Test module / cases |
|-------------|---------------------|
| Exact correlator schema compatibility | `test_verification.py::test_every_scenario_matches_contract_schema` (parametrized ×8), `test_boolean_fields_are_real_booleans`, `test_temperature_within_contract_range`, `test_payload_is_utf8_json_round_trippable` |
| All eight simulation scenarios | `test_all_eight_scenarios_are_registered`, `test_scenario_produces_events` (×8), per-scenario behaviour tests |
| Continuous & realistic GPS movement | `test_gps_is_continuous_within_nominal_scenarios`, `test_integrity_anomaly_deliberately_teleports`, `test_gps_coordinates_are_valid_lat_lon` |
| Stable vehicle & shipment identities | `test_vehicle_id_stable_across_scenario_events`, `test_container_id_stable_per_scenario`, `test_generator_assigns_stable_vehicle_ids_per_round` |
| Unique event IDs & chronological timestamps | `test_event_ids_unique_*`, `test_timestamps_chronological_in_nominal_scenarios`, `test_sequence_monotonic_in_nominal_scenarios`, `test_integrity_anomaly_contains_duplicate_and_regression` |
| Configurable scenario durations | `test_duration_controls_event_count` (×3), `test_longer_duration_yields_at_least_as_many_events`, `test_duration_span_matches_interval`, `test_sub_threshold_duration_rejected` |
| Kafka message keys | `test_message_key_is_vehicle_id`, `test_every_published_message_is_keyed`, `test_published_to_prefixed_output_topic`, `test_message_value_is_utf8_json_bytes` |
| Producer delivery confirmation & failure handling | `test_delivery_confirmation_increments_confirmed`, `test_delivery_failure_increments_failed`, `test_mixed_success_and_failure_counted`, `test_retry_configuration_passed_to_producer`, `test_shutdown_flushes_and_closes_once`, `test_publish_after_shutdown_raises` |
| Configuration validation | `test_missing_sasl_credentials_rejected`, `test_critical_not_greater_than_high_rejected`, `test_invalid_scenario_selection_rejected`, `test_zero_interval_rejected`, `test_topic_prefix_applied_once`, `test_safe_summary_has_no_credentials`, `test_plaintext_protocol_omits_sasl`, `test_defaults_apply_when_optional_env_absent` |

## How to reproduce

```bash
cd /home/condense/workspace/simulator
source /home/condense/workspace/.venv/bin/activate
python -m pytest tests/ -v --tb=short --junitxml=verification-results.xml
```
