"""
Unit tests for the NYC Taxi ingestion script.
"""

import pytest
import pandas as pd
from unittest.mock import patch, MagicMock
from datetime import datetime

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../scripts"))
from ingest_nyc_taxi import clean_dataframe


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_raw_df():
    """Returns a sample raw NYC Taxi DataFrame mimicking real data."""
    return pd.DataFrame({
        "TPEP_PICKUP_DATETIME": [
            "2024-01-15 08:30:00",
            "2024-01-15 09:00:00",
            None,                        # should be dropped
            "2024-01-15 10:00:00",
        ],
        "TPEP_DROPOFF_DATETIME": [
            "2024-01-15 08:50:00",
            "2024-01-15 09:25:00",
            "2024-01-15 10:30:00",
            "2024-01-15 10:20:00",
        ],
        "PASSENGER_COUNT": [1, 2, 1, 0],        # 0 passengers should be dropped
        "TRIP_DISTANCE":   [2.5, 5.1, 3.0, 1.2],
        "FARE_AMOUNT":     [12.5, 18.0, 9.0, 0],  # 0 fare should be dropped
        "PULOCATIONID":    [161, 237, 100, 50],
        "DOLOCATIONID":    [230, 162, 200, 75],
        "PAYMENT_TYPE":    [1, 2, 1, 1],
        "TIP_AMOUNT":      [2.5, 3.0, 1.5, 0],
        "TOTAL_AMOUNT":    [15.0, 21.0, 10.5, 0],
    })


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestCleanDataframe:

    def test_drops_null_pickup_datetime(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert result["TPEP_PICKUP_DATETIME"].isnull().sum() == 0

    def test_drops_zero_passenger_count(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert (result["PASSENGER_COUNT"] == 0).sum() == 0

    def test_drops_zero_fare(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert (result["FARE_AMOUNT"] == 0).sum() == 0

    def test_drops_zero_distance(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert (result["TRIP_DISTANCE"] == 0).sum() == 0

    def test_adds_ingested_at_column(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert "_INGESTED_AT" in result.columns

    def test_adds_source_column(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert "_SOURCE" in result.columns
        assert (result["_SOURCE"] == "nyc_tlc_open_data").all()

    def test_column_names_are_uppercase(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        for col in result.columns:
            assert col == col.upper(), f"Column '{col}' is not uppercase"

    def test_row_count_reduced_after_cleaning(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        assert len(result) < len(sample_raw_df)

    def test_valid_rows_preserved(self, sample_raw_df):
        result = clean_dataframe(sample_raw_df)
        # First two rows are valid
        assert len(result) >= 1


class TestIngestionIntegration:

    @patch("ingest_nyc_taxi.requests.get")
    @patch("ingest_nyc_taxi.pd.read_parquet")
    def test_fetch_returns_dataframe(self, mock_read_parquet, mock_get):
        mock_get.return_value = MagicMock(status_code=200, content=b"fake_parquet")
        mock_read_parquet.return_value = pd.DataFrame({
            "TPEP_PICKUP_DATETIME": ["2024-01-01 08:00:00"],
            "TPEP_DROPOFF_DATETIME": ["2024-01-01 08:30:00"],
            "PASSENGER_COUNT": [1],
            "TRIP_DISTANCE": [2.5],
            "FARE_AMOUNT": [10.0],
        })

        from ingest_nyc_taxi import fetch_nyc_taxi_data
        result = fetch_nyc_taxi_data(2024, 1)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 1
