import polars as pl
import pytest

from binance_dl.parser import COLUMNS, ParseError, parse_csv_bytes, parse_rest_rows
from conftest import kline_row, ms, to_csv

TF = 3_600_000
T0 = ms(2026, 10, 1)


def test_ms_csv_without_header():
    rows = [kline_row(T0 + i * TF, TF) for i in range(3)]
    df = parse_csv_bytes(to_csv(rows), "BTCUSDT")
    assert df.columns == COLUMNS
    assert df.height == 3
    assert df["timestamp"].dt.epoch("ms").to_list() == [T0, T0 + TF, T0 + 2 * TF]
    assert df["symbol"].unique().to_list() == ["BTCUSDT"]
    assert df.schema["trades"] == pl.Int64
    assert df.schema["taker_buy"] == pl.Float64


def test_microsecond_timestamps_are_normalized():
    rows = [kline_row(T0 + i * TF, TF, micro=True) for i in range(2)]
    df = parse_csv_bytes(to_csv(rows), "BTCUSDT")
    assert df["timestamp"].dt.epoch("ms").to_list() == [T0, T0 + TF]


def test_header_row_is_skipped():
    rows = [kline_row(T0, TF)]
    df = parse_csv_bytes(to_csv(rows, header=True), "BTCUSDT")
    assert df.height == 1
    assert df["timestamp"].dt.epoch("ms").to_list() == [T0]


def test_taker_buy_maps_to_base_volume_column():
    row = kline_row(T0, TF)
    df = parse_csv_bytes(to_csv([row]), "BTCUSDT")
    # taker_buy = 10. alan (taker buy BASE volume), quote_volume = 8. alan
    assert df["taker_buy"][0] == pytest.approx(float(row[9]))
    assert df["quote_volume"][0] == pytest.approx(float(row[7]))
    assert df["volume"][0] == pytest.approx(float(row[5]))


def test_timestamp_is_utc_aware():
    df = parse_csv_bytes(to_csv([kline_row(T0, TF)]), "BTCUSDT")
    assert df.schema["timestamp"].time_zone == "UTC"


def test_rest_rows_match_csv_parse():
    rows = [kline_row(T0 + i * TF, TF) for i in range(3)]
    a = parse_csv_bytes(to_csv(rows), "BTCUSDT")
    b = parse_rest_rows(rows, "BTCUSDT")
    assert a.equals(b)


def test_invalid_number_raises_parse_error():
    row = kline_row(T0, TF)
    row[1] = "abc"
    with pytest.raises(ParseError):
        parse_csv_bytes(to_csv([row]), "BTCUSDT")


def test_too_few_columns_raises():
    with pytest.raises(ParseError):
        parse_csv_bytes(b"1,2,3\n4,5,6\n", "BTCUSDT")


def test_empty_input_gives_empty_frame():
    df = parse_csv_bytes(b"", "BTCUSDT")
    assert df.is_empty() and df.columns == COLUMNS
