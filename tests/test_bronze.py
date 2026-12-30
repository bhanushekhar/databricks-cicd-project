import pytest

from retail_pipeline.bronze import (
    REQUIRED_COLUMNS,
    validate_source_columns,
)


def test_valid_columns():
    validate_source_columns(list(REQUIRED_COLUMNS))


def test_missing_columns():
    with pytest.raises(ValueError, match="Missing required columns"):
        validate_source_columns(["transaction_id", "store_id"])


def test_extra_columns_are_allowed():
    columns = list(REQUIRED_COLUMNS) + ["campaign_id"]

    validate_source_columns(columns)