import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery, StreamingQueryException
from utils.utils import create_file_logger
from utils.models import DeltaTable


class LoadBronzeCSVFile:
    """
    Auto Loader CSV -> Bronze table with structured logging.

    - Uses cloudFiles (Auto Loader)
    - Adds `source_file_name` and `load_timestamp`
    - Writes to Delta table via table sink with availableNow trigger
    """

    def __init__(
        self,
        spark: SparkSession,
        folder_path: str,
        target: DeltaTable,
        delimiter: str = ",",
        file_format: str = "csv",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.spark = spark
        self.folder_path = folder_path.rstrip("/")  # normalize
        self.target = target
        self.delimiter = delimiter
        self.file_format = file_format.lower()
        self.logger = logger or create_file_logger(self.__class__.__name__)

        if self.file_format != "csv":
            raise ValueError(
                f"Only CSV is supported in this loader (got: '{self.file_format}')"
            )

    def _reader(self, schema_path: str):
        """
        Build the Auto Loader reader (streaming).
        """
        return (
            self.spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", self.file_format)
            .option("cloudFiles.schemaLocation", f"{schema_path}/{self.target.table}")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("header", "true")
            .option("delimiter", self.delimiter)
            .load(self.folder_path)
        )

    def load_staging_files(self, schema_path: str) -> DataFrame:
        """
        Read CSVs with Auto Loader and add metadata columns.
        Returns a streaming DataFrame.
        """
        self.logger.info(f"Reading files from {self.folder_path}")
        try:
            df = self._reader(schema_path).withColumns(
                {
                    "source_file_name": F.col("_metadata.file_name"),
                    "load_timestamp": F.current_timestamp(),
                }
            )
            return df
        except Exception as e:
            self.logger.exception(f"Failed during DataFrame processing: {e}")
            raise

    def write_to_bronze_table(self, df: DataFrame, checkpoint_root: str) -> None:
        """
        Write the streaming DataFrame to the Bronze Delta table.
        Uses availableNow for run-to-completion behavior.
        """
        checkpoint = f"{checkpoint_root}/{self.target.table}"
        query: Optional[StreamingQuery] = None
        try:
            query = (
                df.writeStream.option("checkpointLocation", checkpoint)
                .trigger(availableNow=True)
                .queryName(f"write_{self.target.fqn}")
                .table(self.target.fqn)  # Delta table sink
            )
            self.logger.info(
                f"stream_started id={query.id} name={query.name} table={self.target.fqn} checkpoint={checkpoint}"
            )
            query.awaitTermination()

            last = query.lastProgress
            if last:
                self.logger.info(f"lastProgress={last}")
            self.logger.info("stream_status=" + query.status.get("message", "n/a"))

        except StreamingQueryException as e:
            qid = getattr(e, "queryId", None) or (query.id if query else "n/a")
            self.logger.error(f"stream_failed id={qid} error={e}")
            raise
        except Exception as e:
            self.logger.exception(
                f"Failed writing to bronze table {self.target.fqn}: {e}"
            )
            raise
