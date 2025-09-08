import logging
from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from utils.utils import create_file_logger
from utils.models import DeltaTable


class LoadCustomersSilver:
    """
    Bronze (Delta + CDF) -> Silver upsert, with bounded dedup and schema hygiene.

    Assumptions:
      - Primary key is (customer_id, valid_from). If you prefer only customer_id, adjust the MERGE condition.
      - Epoch fields are in *seconds* by default; set epoch_in_millis=True if input is in ms.
    """

    def __init__(
        self,
        spark: SparkSession,
        target: DeltaTable,
        source: DeltaTable,
        logger: Optional[logging.Logger] = None,
        epoch_in_millis: bool = False,
    ):
        self.spark = spark
        self.source = source
        self.target = target
        self.logger = logger or create_file_logger(self.__class__.__name__)
        self.epoch_in_millis = epoch_in_millis

    def _to_ts(self, col: F.Column) -> F.Column:
        """
        Convert epoch (s or ms) column to timestamp.
        """
        if self.epoch_in_millis:
            return F.to_timestamp((col.cast("double") / F.lit(1000.0)))
        else:
            return F.to_timestamp(col.cast("double"))

    def _clean_str(self, c: F.Column) -> F.Column:
        """
        Trim and collapse inner whitespace; return NULL for empty strings.
        """
        return F.when(
            F.length(F.trim(c)) > 0, F.regexp_replace(F.trim(c), r"\s+", " ")
        ).otherwise(F.lit(None))

    def extract_json_fields(self, bronze_df: DataFrame) -> DataFrame:
        """
        - Casts all fields deterministically.
        - Normalizes strings.
        - Produces timestamps from epoch inputs.
        - Bounded dedup on (customer_id, valid_from).
        """
        try:
            df = bronze_df.select(
                F.col("customer_id").cast(T.LongType()).alias("customer_id"),
                F.col("tax_id").cast(T.DoubleType()).cast(T.LongType()).alias("tax_id"),
                self._clean_str(F.col("tax_code")).alias("tax_code"),
                self._clean_str(F.col("customer_name")).alias("customer_name"),
                self._clean_str(F.col("state")).alias("state"),
                self._clean_str(F.col("city")).alias("city"),
                self._clean_str(F.col("postcode")).alias("postcode"),
                self._clean_str(F.col("street")).alias("street"),
                self._clean_str(F.col("number")).alias("number"),
                self._clean_str(F.col("unit")).alias("unit"),
                self._clean_str(F.col("region")).alias("region"),
                self._clean_str(F.col("district")).alias("district"),
                F.col("lon").cast(T.DoubleType()).alias("lon"),
                F.col("lat").cast(T.DoubleType()).alias("lat"),
                self._clean_str(F.col("ship_to_address")).alias("ship_to_address"),
                self._to_ts(F.col("valid_from")).alias("valid_from"),
                self._to_ts(F.col("valid_to")).alias("valid_to"),
                self._clean_str(F.col("units_purchased")).alias("units_purchased"),
                F.col("loyalty_segment")
                .cast(T.DoubleType())
                .cast(T.IntegerType())
                .alias("loyalty_segment"),
            )
            df = df.dropDuplicates(["customer_id", "valid_from"])
            return df

        except Exception as e:
            self.logger.error(f"Error extracting JSON fields: {e}", exc_info=True)
            raise

    def upsert_to_delta(self, microbatchDF: DataFrame, batch_id: int):
        """
        Idempotent upsert into the Silver table.
        Matching on (customer_id, valid_from). Adjust as needed.
        """
        try:
            if microbatchDF.isEmpty():
                self.logger.info(f"Batch {batch_id}: no rows; skipping MERGE.")
                return

            delta_tbl = DeltaTable.forName(self.spark, self.target.fqn)

            (
                delta_tbl.alias("t")
                .merge(
                    microbatchDF.alias("s"),
                    """
                    t.customer_id = s.customer_id
                    AND t.valid_from <=> s.valid_from
                    """,
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        except Exception as e:
            self.logger.error(f"Error upserting batch {batch_id}: {e}", exc_info=True)
            raise

    def process_stream(self, checkpoint_path: str) -> None:
        """
        Reads from Delta CDF and performs available-now micro-batch upserts.
        Provide either `starting_timestamp` or `starting_version` for reproducibility.
        """
        try:
            self.logger.info(f"Starting stream loading from {self.source.table}")

            reader = self.spark.readStream.option("readChangeFeed", "true").table(
                self.source.fqn
            )
            source_df = reader
            extracted_df = self.extract_json_fields(source_df)

            query = (
                extracted_df.writeStream.foreachBatch(self.upsert_to_delta)
                .trigger(availableNow=True)  #
                .option(
                    "checkpointLocation",
                    f"{checkpoint_path.rstrip('/')}/{self.target.fqn.replace('.', '_')}",
                )
                .start()
            )

            query.awaitTermination()

            last = query.lastProgress
            if last:
                self.logger.info(f"lastProgress={last}")
            self.logger.info(
                "stream_status="
                + (query.status.get("message", "n/a") if query.status else "n/a")
            )

        except Exception as e:
            self.logger.error(f"Stream processing failed: {e}", exc_info=True)
            raise
