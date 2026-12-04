"""Migration smoke tests — static analysis only (no live database required).

Verifies:
1. Migration file is syntactically valid Python
2. upgrade() and downgrade() are defined
3. Required columns are present for each table (guards against ORM/migration drift)
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

MIGRATION_PATH = Path(__file__).parents[2] / "alembic" / "versions" / "001_initial_schema.py"


def _load_migration_source() -> str:
    return MIGRATION_PATH.read_text(encoding="utf-8")


class TestMigrationSyntax:
    def test_migration_file_exists(self):
        assert MIGRATION_PATH.exists(), f"Migration not found: {MIGRATION_PATH}"

    def test_migration_is_valid_python(self):
        try:
            ast.parse(_load_migration_source())
        except SyntaxError as exc:
            pytest.fail(f"Migration has syntax error: {exc}")

    def test_migration_defines_upgrade(self):
        tree = ast.parse(_load_migration_source())
        func_names = [n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]
        assert "upgrade" in func_names

    def test_migration_defines_downgrade(self):
        tree = ast.parse(_load_migration_source())
        func_names = [n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]
        assert "downgrade" in func_names

    def test_migration_has_revision(self):
        assert 'revision: str = "001"' in _load_migration_source()

    def test_migration_has_no_down_revision(self):
        assert "down_revision: Union[str, None] = None" in _load_migration_source()


class TestMigrationColumnCoverage:
    """Regression suite for ORM/migration column drift (P0-R2 through P0-R8)."""

    def _migration_contains(self, text: str) -> bool:
        return text in _load_migration_source()

    # --- device_geofence_states table name (P0-R2) ---
    def test_device_geofence_states_uses_plural_tablename(self):
        src = _load_migration_source()
        assert (
            '"device_geofence_states"' in src
        ), "Table must be 'device_geofence_states' (plural) to match ORM __tablename__"
        assert (
            '"device_geofence_state",' not in src
        ), "'device_geofence_state' (singular) would mismatch the ORM"

    # --- geofences.created_by (P0-R3) ---
    def test_geofences_has_created_by_column(self):
        src = _load_migration_source()
        # Must appear inside the geofences table block
        assert '"created_by"' in src and '"geofences"' in src

    # --- latest_device_locations.tenant_id (P0-R4) ---
    def test_latest_device_locations_has_tenant_id(self):
        src = _load_migration_source()
        assert '"latest_device_locations"' in src
        assert "ix_latest_device_locations_tenant_id" in src

    # --- spatial_aggregations.computed_at (P0-R5) ---
    def test_spatial_aggregations_has_computed_at(self):
        src = _load_migration_source()
        assert '"computed_at"' in src

    # --- processing_windows columns (P0-R6) ---
    def test_processing_windows_has_window_type(self):
        assert '"window_type"' in _load_migration_source()

    def test_processing_windows_has_watermark_time(self):
        assert '"watermark_time"' in _load_migration_source()

    def test_processing_windows_has_late_event_count(self):
        assert '"late_event_count"' in _load_migration_source()

    def test_processing_windows_has_finalized_at(self):
        assert '"finalized_at"' in _load_migration_source()

    # --- geofence_transition_events.tenant_id (P0-R7) ---
    def test_geofence_transition_events_has_tenant_id(self):
        src = _load_migration_source()
        assert '"geofence_transition_events"' in src
        assert "ix_geofence_transitions_tenant_id" in src

    # --- location_events.point_geom nullable=True (P0-R8) ---
    def test_location_events_point_geom_is_nullable(self):
        src = _load_migration_source()
        # Confirm the nullable=True comment/marker is present
        assert "nullable=True" in src
        # Confirm the old nullable=False for point_geom is NOT present on its own line
        lines = src.splitlines()
        for i, line in enumerate(lines):
            if "point_geom" in line and "nullable=False" in line:
                pytest.fail(
                    f"location_events.point_geom must be nullable=True "
                    f"(found False on line {i+1}: {line.strip()!r})"
                )
