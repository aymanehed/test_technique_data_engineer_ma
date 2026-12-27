from datetime import date
from types import SimpleNamespace

import pytest

import ingest_bronze


def test_get_days():
    days = ingest_bronze.get_days("2023-02")
    assert len(days) == 28
    assert days[0] == date(2023, 2, 1)
    assert days[-1] == date(2023, 2, 28)


def test_count_rows_with_newline_in_a_field():
    assert ingest_bronze.count_rows(b'"id","company"\n"1","Sun\nTaxi"\n"2","Flash"\n') == 2


@pytest.mark.parametrize("nb_rows", [0, 1, 2, 3, 4])
def test_download_day_reads_all_pages(monkeypatch, nb_rows):
    lines = [f'"{i}"\n'.encode() for i in range(nb_rows)]

    def fake_api(fmt, params):
        start = params["$offset"]
        page = lines[start : start + params["$limit"]]
        return SimpleNamespace(content=b'"trip_id"\n' + b"".join(page))

    monkeypatch.setattr(ingest_bronze, "PAGE_SIZE", 2)
    monkeypatch.setattr(ingest_bronze, "call_api", fake_api)

    content, total = ingest_bronze.download_day(date(2023, 1, 1))
    assert content == b'"trip_id"\n' + b"".join(lines)  # un seul header
    assert total == nb_rows


def test_main_fails_when_rows_are_missing(monkeypatch):
    fake_s3 = SimpleNamespace(list_buckets=lambda: {"Buckets": [{"Name": ingest_bronze.BUCKET}]})
    fake_response = SimpleNamespace(json=lambda: [{"n": "32"}])
    monkeypatch.setattr(ingest_bronze, "s3", fake_s3)
    monkeypatch.setattr(ingest_bronze, "ingest_day", lambda day: 1)  # 31 lignes en janvier
    monkeypatch.setattr(ingest_bronze, "call_api", lambda fmt, params: fake_response)

    with pytest.raises(ValueError, match="Il manque des lignes"):
        ingest_bronze.main("2023-01")
