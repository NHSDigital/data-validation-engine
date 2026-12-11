"""Spark implementation for `Pipeline` object."""

import logging
from concurrent.futures import Executor, ThreadPoolExecutor
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from dve.core_engine.backends.base.rules import BaseStepImplementations
import dve.parser.file_handling as fh
from dve.core_engine.backends.base.reference_data import ReferenceConfig
from dve.core_engine.backends.implementations.spark.auditing import SparkAuditingManager
from dve.core_engine.backends.implementations.spark.contract import SparkDataContract
from dve.core_engine.backends.implementations.spark.reference_data import SparkRefDataLoader
from dve.core_engine.backends.implementations.spark.rules import SparkStepImplementations
from dve.core_engine.backends.implementations.spark.spark_helpers import spark_get_entity_count
from dve.core_engine.models import SubmissionInfo
from dve.core_engine.type_hints import URI
from dve.pipeline.pipeline import BaseDVEPipeline
from dve.pipeline.utils import SubmissionStatus, unpersist_all_rdds


# pylint: disable=abstract-method
@spark_get_entity_count
class SparkDVEPipeline(BaseDVEPipeline):
    """
    Polymorphed Pipeline class for running a DVE Pipeline with Spark
    """

    # pylint: disable=R0913
    def __init__(
        self,
        processed_files_path: URI,
        database: str,
        rules_path: Optional[URI],
        submitted_files_path: Optional[URI],
        spark: Optional[SparkSession] = None,
        job_run_id: Optional[int] = None,
        logger: Optional[logging.Logger] = None,
    ):
        self._spark = spark if spark else SparkSession.builder.getOrCreate()
        self._database = database
        self._data_contract = None
        self._step_implementations = None
        self._ref_data = None
        super().__init__(
            processed_files_path,
            rules_path,
            SparkAuditingManager(database=self._database,
                                 run_in_background=True,
                                 spark=self._spark),
            submitted_files_path,
            job_run_id,
            logger,
        )
        
    def get_data_contract(self) -> SparkDataContract:
        with self._dc_lock:
            if not self._data_contract:
                self._data_contract = SparkDataContract(logger = self._logger,
                                                        spark_session = self._spark)
            return self._data_contract
    
    def get_step_implementations_and_ref_data(
        self,
        reference_data_config: dict[str, ReferenceConfig]
        ) -> SparkStepImplementations:
        with self._br_lock:
            if not self._step_implementations:
                self._step_implementations = SparkStepImplementations.register_udfs(spark_session=self._spark)

            if not self._ref_data:
                self._ref_data = SparkRefDataLoader(
                    spark=self._spark,
                    reference_data_config=reference_data_config,
                    dataset_config_uri=fh.get_parent(self._rules_path),  # type: ignore
        )
            
            return self._step_implementations, self._ref_data
      

    # pylint: disable=arguments-differ
    def write_file_to_parquet(  # type: ignore
        self, submission_file_uri: URI, submission_info: SubmissionInfo, output: URI
    ):
        return super().write_file_to_parquet(
            submission_file_uri, submission_info, output, DataFrame
        )

    def business_rule_step(
        self,
        pool: Executor,
        files: list[tuple[SubmissionInfo, Optional[SubmissionStatus]]],
    ):
        successful_files, unsucessful_files, failed_processing = super().business_rule_step(
            pool, files
        )
        unpersist_all_rdds(self._spark)
        return successful_files, unsucessful_files, failed_processing
