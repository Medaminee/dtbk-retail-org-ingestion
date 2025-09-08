import logging
from unittest.mock import MagicMock
import pytest


class DummyDeltaTableObj:
    def __init__(self, catalog="main", schema="silver", table="customers"):
        self.catalog = catalog
        self.schema = schema
        self.table = table

    @property
    def fqn(self):
        return f"{self.catalog}.{self.schema}.{self.table}"


@pytest.fixture
def logger(monkeypatch):
    lg = logging.getLogger("LoadCustomersSilverTest")
    lg.setLevel(logging.INFO)
    # Don’t attach handlers to avoid duplicate output
    monkeypatch.setattr(
        "customers.load_customers_silver.create_file_logger", lambda *_: lg
    )
    return lg


@pytest.fixture
def SUT():
    from customers.load_customers_silver import LoadCustomersSilver

    return LoadCustomersSilver


@pytest.fixture
def spark_and_read_chain():
    spark = MagicMock(name="SparkSession")
    read_opt = MagicMock(name="ReadStreamOptions")
    source_df = MagicMock(name="SourceDataFrame")

    spark.readStream.option.return_value = read_opt
    read_opt.table.return_value = source_df

    return spark, read_opt, source_df


@pytest.fixture
def write_stream_chain():
    write_stream = MagicMock(name="WriteStream")
    foreach_builder = MagicMock(name="ForeachBuilder")
    trigger_builder = MagicMock(name="TriggerBuilder")
    option_builder = MagicMock(name="OptionBuilder")
    query = MagicMock(name="StreamingQuery")

    write_stream.foreachBatch.return_value = foreach_builder
    foreach_builder.trigger.return_value = trigger_builder
    trigger_builder.option.return_value = option_builder
    option_builder.start.return_value = query

    query.lastProgress = {"numInputRows": 5}
    query.status = {"message": "COMPLETED"}

    return write_stream, foreach_builder, trigger_builder, option_builder, query


def test__to_ts_seconds_vs_millis(SUT, logger, monkeypatch):
    # Patch PySpark funcs used inside _to_ts
    mod = __import__("customers.load_customers_silver", fromlist=["*"])
    called = {"to_ts": 0, "lit": 0}

    def fake_to_timestamp(arg):
        called["to_ts"] += 1
        return "TS"

    def fake_lit(x):
        called["lit"] += 1
        return MagicMock(name="LIT")

    monkeypatch.setattr(mod.F, "to_timestamp", fake_to_timestamp)
    monkeypatch.setattr(mod.F, "lit", fake_lit)

    col = MagicMock(name="COL")
    col.cast.return_value = MagicMock(name="COL_DOUBLE")

    obj = SUT(
        MagicMock(),
        DummyDeltaTableObj(),
        DummyDeltaTableObj(),
        logger=logger,
        epoch_in_millis=False,
    )
    res_s = obj._to_ts(col)
    assert res_s == "TS"
    assert called["to_ts"] == 1
    assert called["lit"] == 0  # no division by 1000 in seconds mode

    obj_ms = SUT(
        MagicMock(),
        DummyDeltaTableObj(),
        DummyDeltaTableObj(),
        logger=logger,
        epoch_in_millis=True,
    )
    res_m = obj_ms._to_ts(col)
    assert res_m == "TS"
    assert called["to_ts"] == 2
    assert called["lit"] == 1  # divisor used


def test_extract_json_fields_selects_and_dedups(SUT, logger, monkeypatch):
    mod = __import__("customers.load_customers_silver", fromlist=["*"])

    def mk_col(_name):
        c = MagicMock(name=f"COL[{_name}]")
        c.cast.return_value = c
        c.alias.return_value = c
        return c

    monkeypatch.setattr(mod.F, "col", lambda name: mk_col(name))
    monkeypatch.setattr(mod.F, "to_timestamp", lambda *a, **k: MagicMock(name="TS"))
    monkeypatch.setattr(mod.F, "lit", lambda *a, **k: MagicMock(name="LIT"))

    customer = SUT(
        MagicMock(), DummyDeltaTableObj(), DummyDeltaTableObj(), logger=logger
    )
    monkeypatch.setattr(customer, "_clean_str", lambda c: MagicMock(name="CLEANED"))
    monkeypatch.setattr(customer, "_to_ts", lambda c: MagicMock(name="TS"))

    bronze_df = MagicMock(name="bronze_df")
    after_select = MagicMock(name="after_select")
    after_dedup = MagicMock(name="after_dedup")

    bronze_df.select.return_value = after_select
    after_select.dropDuplicates.return_value = after_dedup

    out = customer.extract_json_fields(bronze_df)

    assert bronze_df.select.call_count == 1
    args, kwargs = bronze_df.select.call_args
    assert len(args) == 19

    after_select.dropDuplicates.assert_called_once_with(["customer_id", "valid_from"])

    assert out is after_dedup


def test_extract_json_fields_logs_and_raises_on_error(SUT, logger, caplog, monkeypatch):
    import customers.load_customers_silver as mod

    customer = SUT(
        MagicMock(), DummyDeltaTableObj(), DummyDeltaTableObj(), logger=logger
    )

    def mk_col(_name):
        c = MagicMock(name=f"COL[{_name}]")
        c.cast.return_value = c
        c.alias.return_value = c
        return c

    monkeypatch.setattr(mod.F, "col", lambda name: mk_col(name))
    monkeypatch.setattr(mod.F, "to_timestamp", lambda *a, **k: MagicMock(name="TS"))
    monkeypatch.setattr(mod.F, "lit", lambda *a, **k: MagicMock(name="LIT"))

    monkeypatch.setattr(customer, "_clean_str", lambda c: MagicMock(name="CLEANED"))
    monkeypatch.setattr(customer, "_to_ts", lambda c: MagicMock(name="TS"))

    bronze_df = MagicMock()
    bronze_df.select.side_effect = RuntimeError("boom")

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError):
            customer.extract_json_fields(bronze_df)

    assert any("Error extracting JSON fields" in r.getMessage() for r in caplog.records)


def test_upsert_to_delta_skips_when_empty_batch(SUT, logger, monkeypatch, caplog):
    import customers.load_customers_silver as mod

    customer = SUT(
        MagicMock(), DummyDeltaTableObj(), DummyDeltaTableObj(), logger=logger
    )

    calls = {"forName": 0}

    class DeltaTableStub:
        @classmethod
        def forName(cls, _spark, _name):
            calls["forName"] += 1
            return MagicMock()

    monkeypatch.setattr(mod, "DeltaTable", DeltaTableStub)

    micro = MagicMock()
    micro.isEmpty.return_value = True

    with caplog.at_level(logging.INFO):
        customer.upsert_to_delta(micro, batch_id=7)

    assert calls["forName"] == 0
    assert any("no rows; skipping MERGE" in r.getMessage() for r in caplog.records)


def test_upsert_to_delta_merges_when_not_empty(SUT, logger, monkeypatch):
    mod = __import__("customers.load_customers_silver", fromlist=["*"])
    spark = MagicMock(name="SparkSession")
    target = DummyDeltaTableObj()
    customer = SUT(
        spark, target, DummyDeltaTableObj(table="bronze_customers"), logger=logger
    )

    micro = MagicMock()
    micro.isEmpty.return_value = False

    delta_tbl = MagicMock(name="DeltaTable")
    merger = MagicMock(name="MergeBuilder")
    when_matched = MagicMock(name="WhenMatched")
    when_not_matched = MagicMock(name="WhenNotMatched")

    delta_tbl.alias.return_value = delta_tbl
    delta_tbl.merge.return_value = merger
    merger.whenMatchedUpdateAll.return_value = when_matched
    when_matched.whenNotMatchedInsertAll.return_value = when_not_matched
    when_not_matched.execute.return_value = None

    class DeltaTableStub:
        @classmethod
        def forName(cls, _spark, _name):
            return delta_tbl

    monkeypatch.setattr(mod, "DeltaTable", DeltaTableStub)

    customer.upsert_to_delta(micro, batch_id=42)

    delta_tbl.merge.assert_called_once()
    when_not_matched.execute.assert_called_once()


def test_upsert_to_delta_logs_and_raises_on_error(SUT, logger, monkeypatch, caplog):
    import customers.load_customers_silver as mod

    spark = MagicMock()
    customer = SUT(spark, DummyDeltaTableObj(), DummyDeltaTableObj(), logger=logger)

    micro = MagicMock()
    micro.isEmpty.return_value = False

    delta_tbl = MagicMock()
    delta_tbl.alias.return_value = delta_tbl
    delta_tbl.merge.side_effect = RuntimeError("merge failed")

    class DeltaTableStub:
        @classmethod
        def forName(cls, _spark, _name):
            return delta_tbl

    monkeypatch.setattr(mod, "DeltaTable", DeltaTableStub)

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError):
            customer.upsert_to_delta(micro, 1)

    assert any("Error upserting batch 1" in r.getMessage() for r in caplog.records)


def test_process_stream_happy_path(
    SUT, logger, spark_and_read_chain, write_stream_chain, monkeypatch
):
    spark, read_opt, source_df = spark_and_read_chain
    write_stream, foreach_builder, trigger_builder, option_builder, query = (
        write_stream_chain
    )

    target = DummyDeltaTableObj()
    source = DummyDeltaTableObj(schema="bronze", table="customers_cdf")
    customer = SUT(spark, target, source, logger=logger)

    transformed_df = MagicMock(name="TransformedDF")
    transformed_df.writeStream = write_stream
    monkeypatch.setattr(customer, "extract_json_fields", lambda df: transformed_df)

    customer.process_stream(checkpoint_path="/chk")

    spark.readStream.option.assert_called_with("readChangeFeed", "true")
    read_opt.table.assert_called_once_with(source.fqn)

    write_stream.foreachBatch.assert_called_once()
    fn = write_stream.foreachBatch.call_args[0][0]
    assert callable(fn)
    assert getattr(fn, "__name__", None) == "upsert_to_delta"
    assert getattr(fn, "__self__", None) is customer

    foreach_builder.trigger.assert_called_once_with(availableNow=True)
    option_calls = [c for c in trigger_builder.option.call_args_list]
    assert any(c.args[0] == "checkpointLocation" for c in option_calls)
    assert option_builder.start.called

    query.awaitTermination.assert_called_once()


def test_process_stream_logs_and_raises_on_error(
    SUT, logger, spark_and_read_chain, write_stream_chain, monkeypatch, caplog
):
    spark, read_opt, source_df = spark_and_read_chain
    write_stream, foreach_builder, trigger_builder, option_builder, query = (
        write_stream_chain
    )

    target = DummyDeltaTableObj()
    source = DummyDeltaTableObj(schema="bronze", table="customers_cdf")
    customer = SUT(spark, target, source, logger=logger)

    transformed_df = MagicMock(name="TransformedDF")
    transformed_df.writeStream = write_stream
    monkeypatch.setattr(customer, "extract_json_fields", lambda df: transformed_df)

    option_builder.start.side_effect = RuntimeError("start failed")

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError):
            customer.process_stream("/chk")

        assert any("Stream processing failed" in r.getMessage() for r in caplog.records)
