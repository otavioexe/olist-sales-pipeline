"""Input verification, delivery identity and landing archive (no database)."""

import pytest

from olist_pipeline import landing
from olist_pipeline.bronze import with_lineage
from olist_pipeline.errors import BlockingError
from olist_pipeline.sources import ORDERS
from tests.builders import statement_example


def test_valid_delivery_verifies_with_all_columns_as_text(tmp_path):
    verified = landing.verify_inputs(statement_example().write(tmp_path / "d"))
    assert set(verified.frames) == {"customers", "products", "orders", "order_items",
                                    "order_payments"}  # fmt: skip
    assert all(dtype == "String" for f in verified.frames.values() for dtype in map(str, f.dtypes))


def test_missing_file_is_blocking_and_names_the_file(tmp_path):
    folder = statement_example().write(tmp_path / "d", skip=("order_payments",))
    with pytest.raises(BlockingError, match="olist_order_payments_dataset.csv") as exc:
        landing.verify_inputs(folder)
    assert exc.value.check == "files_present"


def test_missing_column_is_blocking_and_names_the_column(tmp_path):
    folder = statement_example().write(tmp_path / "d")
    path = folder / ORDERS.file_name
    lines = path.read_text().splitlines()
    path.write_text("\n".join(line.rsplit(",", 1)[0] for line in lines) + "\n")
    with pytest.raises(BlockingError, match="order_estimated_delivery_date") as exc:
        landing.verify_inputs(folder)
    assert exc.value.check == "required_columns"


def test_archive_is_written_once_per_distinct_delivery(tmp_path):
    folder = statement_example().write(tmp_path / "d")
    first = landing.archive(folder, tmp_path / "landing")
    second = landing.archive(folder, tmp_path / "landing")
    assert first.is_new and not second.is_new
    assert first.path == second.path
    assert (first.path / landing.MANIFEST).is_file()
    assert len(list((tmp_path / "landing").iterdir())) == 1


def test_crlf_copy_is_a_new_delivery_with_identical_row_hashes(tmp_path):
    lf = statement_example().write(tmp_path / "lf")
    crlf = statement_example().write(tmp_path / "crlf", line_ending="\r\n")
    a = landing.archive(lf, tmp_path / "landing")
    b = landing.archive(crlf, tmp_path / "landing")
    assert a.delivery_id != b.delivery_id  # different bytes...
    hashes = [
        with_lineage(landing.verify_inputs(f).frames["orders"], ORDERS)["_source_hash"].to_list()
        for f in (lf, crlf)
    ]
    assert hashes[0] == hashes[1]  # ...same content


def test_ledger_round_trip(tmp_path):
    landing.append_ledger(tmp_path, {"run_id": 1, "outcome": "accepted"})
    landing.append_ledger(tmp_path, {"run_id": 2, "outcome": "rejected"})
    assert [e["run_id"] for e in landing.read_ledger(tmp_path)] == [1, 2]


def test_duplicated_header_column_is_blocking(tmp_path):
    folder = statement_example().write(tmp_path / "d")
    path = folder / ORDERS.file_name
    lines = path.read_text().splitlines()
    path.write_text(
        "\n".join([lines[0] + ",order_status"] + [ln + ",x" for ln in lines[1:]]) + "\n"
    )
    with pytest.raises(BlockingError, match="duplicated column") as exc:
        landing.verify_inputs(folder)
    assert exc.value.check == "required_columns"


def test_torn_ledger_line_is_skipped_and_never_glued_to_the_next_entry(tmp_path):
    landing.append_ledger(tmp_path, {"run_id": 1, "outcome": "accepted"})
    with (tmp_path / landing.LEDGER).open("a") as fh:
        fh.write('{"run_id": 2, "outc')  # process killed mid-write
    landing.append_ledger(tmp_path, {"run_id": 3, "outcome": "accepted"})
    assert [e["run_id"] for e in landing.read_ledger(tmp_path)] == [1, 3]
