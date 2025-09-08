# tests/test_load_bronze_csv_file.py
import logging
from dataclasses import dataclass
from unittest.mock import MagicMock
import pytest


@dataclass
class DummyDeltaTable:
    catalog: str = "main"
    schema: str = "bronze"
    table: str = "customers"

    @property
    def fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"


@pytest.fixture
def logger(monkeypatch):
    lg = logging.getLogger("LoadBronzeCSVFileTest")
    lg.setLevel(logging.INFO)
    lg.handlers = [h for h in lg.handlers if not isinstance(h, logging.NullHandler)]
    monkeypatch.setattr("utils.utils.create_file_logger", lambda *_: lg)
    return lg


@pytest.fixture
def spark_and_reader_chain():
    """
    Build a chain for spark.readStream.format(...).option(...).load(...)
    returning a streaming DataFrame mock.
    """
    spark = MagicMock(name="SparkSession")
    reader = MagicMock(name="ReaderChain")
    df_stream = MagicMock(name="StreamingDataFrame")

    spark.readStream.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = df_stream

    return spark, reader, df_stream


@pytest.fixture
def write_stream_chain():
    """
    Build a chain for df.writeStream.option(...).trigger(...).queryName(...).table(...)
    returning a StreamingQuery mock.
    """
    write_stream = MagicMock(name="WriteStream")
    query = MagicMock(name="StreamingQuery")
    query.id = "q-123"
    query.name = "write_main.bronze.customers"
    query.lastProgress = {"numInputRows": 10}
    query.status = {"message": "ACTIVE"}

    write_stream.option.return_value = write_stream
    write_stream.trigger.return_value = write_stream
    write_stream.queryName.return_value = write_stream
    write_stream.table.return_value = query

    return write_stream, query


@pytest.fixture
def SUT():
    from retail_org_common.load_bronze_csv_file import LoadBronzeCSVFile

    return LoadBronzeCSVFile


# ---- Tests ------------------------------------------------------------------


def test_init_rejects_non_csv(SUT, spark_and_reader_chain, logger):
    spark, _, _ = spark_and_reader_chain
    with pytest.raises(ValueError) as ei:
        SUT(
            spark,
            "/path/incoming",
            DummyDeltaTable(),
            file_format="json",
            logger=logger,
        )
    assert "Only CSV is supported" in str(ei.value)


def test_reader_builds_with_expected_options(SUT, spark_and_reader_chain, logger):
    spark, reader, _ = spark_and_reader_chain
    target = DummyDeltaTable()
    loader = SUT(spark, "/path/incoming/", target, delimiter=";", logger=logger)

    _ = loader._reader("/mnt/schemas")

    spark.readStream.format.assert_called_once_with("cloudFiles")

    expected_opts = {
        ("cloudFiles.format", "csv"),
        ("cloudFiles.schemaLocation", "/mnt/schemas/customers"),
        ("cloudFiles.inferColumnTypes", "true"),
        ("header", "true"),
        ("delimiter", ";"),
    }
    got_opts = {(args[0], args[1]) for args, _ in reader.option.call_args_list}
    assert expected_opts.issubset(got_opts)
    reader.load.assert_called_once_with("/path/incoming")


def test_load_staging_files_adds_metadata_columns(
    SUT, spark_and_reader_chain, logger, monkeypatch
):
    import retail_org_common.load_bronze_csv_file as mod  # <- use your actual path

    monkeypatch.setattr(mod.F, "col", lambda *args, **kwargs: "DUMMY_COL")
    monkeypatch.setattr(mod.F, "current_timestamp", lambda: "DUMMY_TS")

    spark, reader, df_stream = spark_and_reader_chain
    target = DummyDeltaTable()
    loader = SUT(spark, "/src", target, logger=logger)

    df_stream.withColumns.return_value = df_stream

    df = loader.load_staging_files("/schemas")

    reader.load.assert_called_once()

    (cols_arg,), _ = df_stream.withColumns.call_args
    assert "source_file_name" in cols_arg
    assert "load_timestamp" in cols_arg

    assert df is df_stream


def test_load_staging_files_logs_and_raises_on_reader_error(
    SUT, spark_and_reader_chain, caplog, logger
):
    spark, reader, _ = spark_and_reader_chain
    target = DummyDeltaTable()
    loader = SUT(spark, "/src", target, logger=logger)

    reader.load.side_effect = RuntimeError("boom")

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError):
            loader.load_staging_files("/schemas")

        assert any(
            "Failed during DataFrame processing" in rec.getMessage()
            for rec in caplog.records
        )


def test_write_to_bronze_table_happy_path(
    SUT, spark_and_reader_chain, write_stream_chain, logger
):
    spark, _, df_stream = spark_and_reader_chain
    write_stream, query = write_stream_chain
    target = DummyDeltaTable()

    df_stream.writeStream = write_stream

    loader = SUT(spark, "/src", target, logger=logger)
    loader.write_to_bronze_table(df_stream, "/chk")

    assert ("checkpointLocation", "/chk/customers") in {
        (args[0], args[1]) for args, _ in write_stream.option.call_args_list
    }

    write_stream.trigger.assert_called_once_with(availableNow=True)

    write_stream.queryName.assert_called_once_with(f"write_{target.fqn}")

    write_stream.table.assert_called_once_with(target.fqn)
    query.awaitTermination.assert_called_once()


def test_write_to_bronze_table_stream_exception_is_logged_and_raised(
    SUT, spark_and_reader_chain, write_stream_chain, monkeypatch, caplog, logger
):
    spark, _, df_stream = spark_and_reader_chain
    write_stream, _ = write_stream_chain
    df_stream.writeStream = write_stream
    target = DummyDeltaTable()

    class DummySQE(Exception):
        def __init__(self, msg="stream broke"):
            super().__init__(msg)
            self.queryId = "dummy-qid"

    import retail_org_common.load_bronze_csv_file as your_module

    monkeypatch.setattr(your_module, "StreamingQueryException", DummySQE)

    write_stream.table.side_effect = DummySQE("kaboom")

    loader = SUT(spark, "/src", target, logger=logger)

    with caplog.at_level(logging.ERROR):
        with pytest.raises(DummySQE):
            loader.write_to_bronze_table(df_stream, "/chk")

        assert any("stream_failed id=" in rec.getMessage() for rec in caplog.records)


def test_write_to_bronze_table_generic_exception_is_logged_and_raised(
    SUT, spark_and_reader_chain, write_stream_chain, caplog, logger
):
    spark, _, df_stream = spark_and_reader_chain
    write_stream, _ = write_stream_chain
    df_stream.writeStream = write_stream
    target = DummyDeltaTable()

    query = write_stream.table.return_value
    query.awaitTermination.side_effect = RuntimeError("await failed")

    loader = SUT(spark, "/src", target, logger=logger)

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError):
            loader.write_to_bronze_table(df_stream, "/chk")

        assert any(
            f"Failed writing to bronze table {target.fqn}" in rec.getMessage()
            for rec in caplog.records
        )
