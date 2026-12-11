"""DuckDB implementation for `Pipeline` object."""

from concurrent.futures import ThreadPoolExecutor
import logging
from typing import Optional

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from dve.core_engine.backends.base.contract import BaseDataContract
from dve.core_engine.backends.base.rules import BaseStepImplementations
import dve.parser.file_handling as fh
from dve.core_engine.backends.base.reference_data import ReferenceConfig
from dve.core_engine.backends.implementations.duckdb.auditing import DDBAuditingManager
from dve.core_engine.backends.implementations.duckdb.contract import DuckDBDataContract
from dve.core_engine.backends.implementations.duckdb.duckdb_helpers import create_duckdb_connection, duckdb_get_entity_count
from dve.core_engine.backends.implementations.duckdb.reference_data import DuckDBRefDataLoader
from dve.core_engine.backends.implementations.duckdb.rules import DuckDBStepImplementations
from dve.core_engine.models import SubmissionInfo
from dve.core_engine.type_hints import URI
from dve.pipeline.pipeline import BaseDVEPipeline


# pylint: disable=abstract-method
@duckdb_get_entity_count
class DDBDVEPipeline(BaseDVEPipeline):
    """
    Modified Pipeline class for running a DVE Pipeline with Spark
    """

    # pylint: disable=R0913
    def __init__(
        self,
        processed_files_path: URI,
        rules_path: Optional[URI],
        submitted_files_path: Optional[URI],
        database_uri: Optional[URI] = None,
        job_run_id: Optional[int] = None,
        logger: Optional[logging.Logger] = None,
    ):
        self._database_uri = database_uri
        self._connection = create_duckdb_connection(
            database_uri=database_uri,
            read_only=False
        )
        super().__init__(
            processed_files_path,
            rules_path,
            DDBAuditingManager(
                database_uri=self._database_uri,
                run_in_background=True,
                connection=self._connection  
            ),
            submitted_files_path,
            job_run_id,
            logger,
        )
    
    def get_data_contract(self) -> DuckDBDataContract:
        _conn = create_duckdb_connection(
            database_uri=self._database_uri,
            read_only=False
        )
        return DuckDBDataContract(connection=_conn,
                                  logger=self._logger)
    
    
    def get_step_implementations_and_ref_data(
        self,
        reference_data_config: dict[str, ReferenceConfig]
        ) -> tuple[DuckDBStepImplementations, DuckDBRefDataLoader]:
        with self._br_lock:
            _conn = create_duckdb_connection(
            database_uri=self._database_uri,
            read_only=False)
            return (DuckDBStepImplementations.register_udfs(connection=_conn,
                                                           logger=self._logger),
                   DuckDBRefDataLoader(connection=_conn,
                                       reference_data_config=reference_data_config,
                                       dataset_config_uri=fh.get_parent(self._rules_path)))
    
    
    def init_reference_data_loader(
        self, reference_data_config: dict[str, ReferenceConfig], **kwargs
    ) -> DuckDBRefDataLoader:
        return DuckDBRefDataLoader(
            reference_data_config=reference_data_config,
            dataset_config_uri=fh.get_parent(self._rules_path),  # type: ignore
            **kwargs
        )

    # pylint: disable=arguments-differ
    def write_file_to_parquet(  # type: ignore
        self, submission_file_uri: URI, submission_info: SubmissionInfo, output: URI
    ):
        return super().write_file_to_parquet(
            submission_file_uri, submission_info, output, DuckDBPyRelation
        )
