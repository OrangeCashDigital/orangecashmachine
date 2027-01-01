# -*- coding: utf-8 -*-
"""Characterization tests for OHLCVTransformer (native Polars contract)."""

import inspect
from datetime import datetime, timezone

import polars as pl
import pytest
from market_data.application.use_cases.ohlcv_transformer import OHLCVTransformer
from market_data.ports.outbound.transformer import OHLCVTransformerPort

TS = 1_732_560_000_000


def _frame(
    timestamps: list[int],
    open_: list[float],
    high: list[float] | None = None,
    low: list[float] | None = None,
    close: list[float] | None = None,
    volume: list[float] | None = None,
) -> pl.DataFrame:
    size = len(timestamps)
    return pl.DataFrame(
        {
            "timestamp": pl.Series(timestamps, dtype=pl.Int64),
            "open": pl.Series(open_, dtype=pl.Float64),
            "high": pl.Series(high or [value + 2.0 for value in open_], dtype=pl.Float64),
            "low": pl.Series(low or [value - 1.0 for value in open_], dtype=pl.Float64),
            "close": pl.Series(close or [value + 1.0 for value in open_], dtype=pl.Float64),
            "volume": pl.Series(volume or [10.0] * size, dtype=pl.Float64),
        }
    )


def test_empty_frame_returns_canonical_schema_with_quality_flag() -> None:
    df = pl.DataFrame(schema={col: pl.Float64 for col in OHLCVTransformer.REQUIRED_COLUMNS})

    result = OHLCVTransformer.transform(df)

    assert result.is_empty()
    assert set(result.columns) == set([*OHLCVTransformer.REQUIRED_COLUMNS, "quality_flag"])


def test_missing_required_column_fails_fast() -> None:
    df = _frame([TS], [100.0]).drop("volume")

    with pytest.raises(ValueError, match="Missing OHLCV columns"):
        OHLCVTransformer.transform(df)


def test_epoch_ms_timestamps_are_normalized_to_utc_microseconds() -> None:
    result = OHLCVTransformer.transform(_frame([TS], [100.0]))

    assert result["timestamp"].dtype == pl.Datetime("us", "UTC")
    assert result["timestamp"][0] == datetime.fromtimestamp(TS / 1000, tz=timezone.utc)


def test_datetime_timestamps_are_normalized_to_utc_microseconds() -> None:
    df = _frame([TS], [100.0]).with_columns(
        pl.Series(
            "timestamp",
            [datetime(2024, 11, 25, 15, 0)],
            dtype=pl.Datetime("ms"),
        )
    )

    result = OHLCVTransformer.transform(df)

    assert result["timestamp"].dtype == pl.Datetime("us", "UTC")
    assert result["timestamp"][0] == datetime(2024, 11, 25, 15, 0, tzinfo=timezone.utc)


def test_aware_datetime_timestamps_are_converted_to_utc() -> None:
    df = _frame([TS], [100.0]).with_columns(
        pl.Series(
            "timestamp",
            [datetime(2024, 11, 25, 15, 0)],
            dtype=pl.Datetime("ms", "America/Chicago"),
        )
    )

    result = OHLCVTransformer.transform(df)

    assert result["timestamp"].dtype == pl.Datetime("us", "UTC")
    assert result["timestamp"][0] == datetime(2024, 11, 25, 15, 0, tzinfo=timezone.utc)


def test_unparseable_numeric_and_timestamp_values_are_dropped() -> None:
    df = pl.DataFrame(
        {
            "timestamp": pl.Series([str(TS), "invalid"], dtype=pl.Utf8),
            "open": pl.Series(["100.0", "invalid"], dtype=pl.Utf8),
            "high": pl.Series([102.0, 102.0], dtype=pl.Float64),
            "low": pl.Series([99.0, 99.0], dtype=pl.Float64),
            "close": pl.Series([101.0, 101.0], dtype=pl.Float64),
            "volume": pl.Series([10.0, 10.0], dtype=pl.Float64),
        }
    )

    result = OHLCVTransformer.transform(df)

    assert len(result) == 1
    assert result["open"][0] == 100.0
    assert all(result[col].dtype == pl.Float64 for col in OHLCVTransformer.NUMERIC_COLUMNS)


def test_rows_are_sorted_by_timestamp_ascending() -> None:
    df = _frame([TS + 60_000, TS], [101.0, 100.0])

    result = OHLCVTransformer.transform(df)

    assert result["open"].to_list() == [100.0, 101.0]
    assert result["timestamp"].is_sorted()


def test_duplicate_timestamps_keep_first_row() -> None:
    df = _frame([TS, TS], [100.0, 105.0])

    result = OHLCVTransformer.transform(df)

    assert len(result) == 1
    assert result["open"][0] == 100.0


def test_output_columns_are_ohlcv_plus_quality_flag() -> None:
    result = OHLCVTransformer.transform(_frame([TS], [100.0]))

    assert result.columns == [*OHLCVTransformer.REQUIRED_COLUMNS, "quality_flag"]
    assert result["quality_flag"].dtype == pl.Utf8
    assert result["quality_flag"].to_list() == ["clean"]


def test_implementation_satisfies_ohlcv_transformer_port() -> None:
    """Contrato de puerto (DIP): la implementación satisface OHLCVTransformerPort.

    `ohlcv_fetcher` (adapter inbound) anota el transformer por el puerto, no por
    la clase concreta. Este test fija la superficie estructural del contrato —
    método `transform`, parámetros y defaults — para que la deriva
    puerto↔implementación sea una regresión detectada, no un bug en runtime.
    """
    # runtime_checkable: la clase satisface el puerto estructuralmente.
    assert isinstance(OHLCVTransformer, OHLCVTransformerPort)

    port_sig = inspect.signature(OHLCVTransformerPort.transform)
    impl_sig = inspect.signature(OHLCVTransformer.transform)
    port_params = {n: p.default for n, p in port_sig.parameters.items() if n != "self"}
    impl_params = {n: p.default for n, p in impl_sig.parameters.items() if n != "cls"}
    assert port_params == impl_params
