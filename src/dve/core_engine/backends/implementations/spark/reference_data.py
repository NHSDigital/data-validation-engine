# pylint: disable=no-member
"""A reference data loader for Spark."""

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

from dve.core_engine.backends.base.reference_data import (
    BaseRefDataLoader,
    ReferenceConfig,
    ReferenceTable,
    mark_refdata_file_extension,
)
from dve.core_engine.type_hints import EntityName
from dve.parser.type_hints import URI


# pylint: disable=too-few-public-methods
class SparkRefDataLoader(BaseRefDataLoader[DataFrame]):
    """A reference data loader using already existing Apache Spark Tables."""

    def __init__(
        self,
        spark: SparkSession,
        reference_data_config: dict[EntityName, ReferenceConfig],
        dataset_config_uri: URI,
        **kwargs,
    ) -> None:
        super().__init__(reference_data_config, dataset_config_uri, **kwargs)
        self.spark = spark
        if not self.spark:
            raise AttributeError("Spark session must be provided")

    def load_table(self, config: ReferenceTable) -> DataFrame:
        return self.spark.table(f"{config.fq_table_name}")

    @mark_refdata_file_extension("parquet")
    def load_parquet_file(self, uri: str) -> DataFrame:
        """Load a parquet file into a spark dataframe"""
        return self.spark.read.parquet(uri)

    def add_submission_info_to_reference_data(self, submission_info: dict[str, Any]) -> DataFrame:
        """Load submission info into a reference data entity"""
        schema_lookup = {
            "datetime_received": TimestampType(),
            "date_updated": DateType(),
            "time_updated": TimestampType(),
        }
        df = self.spark.createDataFrame(
            [submission_info], # type: ignore
            schema=StructType(
                [
                    StructField(fld, schema_lookup.get(fld, StringType()))
                    for fld in submission_info.keys()
                ]
            ),
        )
        self.entity_cache["dve_submission_info"] = df
        return df
