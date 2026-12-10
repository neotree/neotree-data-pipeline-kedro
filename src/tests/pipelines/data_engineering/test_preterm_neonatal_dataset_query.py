import sys

if not any(arg.startswith("--env=") for arg in sys.argv):
    sys.argv.append("--env=dev")

import pytest

from data_pipeline.pipelines.data_engineering.queries.create_preterm_neonatal_dataset_sql import (
    preterm_neonatal_dataset_query,
    preterm_neonatal_dataset_select,
)

ADMISSION_COLUMNS = ["facility", "uid", "DateTimeAdmission.value", "Gestation.value"]
DISCHARGE_COLUMNS = ["facility", "uid"]


def test_missing_optional_columns_become_null_instead_of_failing():
    sql = preterm_neonatal_dataset_select(ADMISSION_COLUMNS, DISCHARGE_COLUMNS)

    assert 'a."Gender.label"' not in sql
    assert 'd."NeotreeOutcome.value"' not in sql
    assert 'AS "Neonatal Outcome"' in sql
    assert 'AS "Admission Reason"' in sql


def test_existing_columns_are_referenced():
    sql = preterm_neonatal_dataset_select(
        ADMISSION_COLUMNS + ["Gender.label", "Gender.value", "AdmReason.value"],
        DISCHARGE_COLUMNS + ["NeoTreeOutcome.value", "DateTimeDeath.value"],
    )

    assert 'a."Gender.label"::text' in sql
    assert "'Female'" in sql
    assert "REGEXP_SPLIT_TO_TABLE" in sql
    assert 'd."NeoTreeOutcome.value"::text' in sql
    assert 'd."DateTimeDeath.value" AS "Date of Death"' in sql


def test_output_column_names_and_filters_match_the_original_view():
    sql = preterm_neonatal_dataset_select(ADMISSION_COLUMNS, DISCHARGE_COLUMNS)
    expected = [
        "Facility", "UID", "Date of Admission", "Date of Discharge", "Date of Death",
        "Gestational Age", "Gender", "Type of Birth", "Birth Weight", "Mode of Delivery",
        "Place of Birth", "APGAR at 1 Minute", "APGAR at 5 Minutes", "Admission Reason",
        "Surgical or Congenital Condition", "Other Surgical Conditions", "Length",
        "Head Circumference", "Skin", "Feeds", "Sepsis Risk Factors", "Danger Signs",
        "Antenatal Steroids", "Medication Given", "Maternal Age", "Maternal HIV Test Result",
        "Parity", "Antenatal Care", "Neonatal Outcome",
    ]
    positions = [sql.index(f'AS "{name}"') for name in expected]
    assert positions == sorted(positions)
    assert "< 37" in sql
    assert "WHEN 'BPH' THEN TIMESTAMP '2024-10-24'" in sql
    assert "CURRENT_DATE + INTERVAL '1 day'" in sql


@pytest.mark.parametrize("missing", ["uid", "DateTimeAdmission.value", "Gestation.value"])
def test_required_admission_columns_are_enforced(missing):
    columns = [c for c in ADMISSION_COLUMNS if c != missing]
    with pytest.raises(ValueError):
        preterm_neonatal_dataset_select(columns, DISCHARGE_COLUMNS)


def test_query_builds_then_swaps_and_handles_legacy_view():
    query = preterm_neonatal_dataset_query(ADMISSION_COLUMNS, DISCHARGE_COLUMNS)
    statements = [s.strip() for s in query.split(";;") if s.strip()]

    assert statements[0].startswith("DROP TABLE IF EXISTS derived.preterm_neonatal_dataset_new")
    assert statements[1].startswith("CREATE TABLE derived.preterm_neonatal_dataset_new AS")
    assert statements[2].startswith("DO $do$")
    assert "DROP VIEW derived.preterm_neonatal_dataset" in statements[2]
    assert "RENAME TO preterm_neonatal_dataset" in statements[2]
    assert len(statements) == 3
