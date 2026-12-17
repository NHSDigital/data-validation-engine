"""Models used by core_engine

Models for parametersied pipeline execution - also used by API service
"""

import datetime as dt
import json
import os
import uuid
from collections.abc import MutableMapping
from pathlib import Path
from typing import Any, Optional

from pydantic import (
    UUID4,
    BaseModel,
    Field,
    FilePath,
    ValidationInfo,
    computed_field,
    field_validator,
)

from dve.core_engine.backends.metadata.contract import ReaderConfig
from dve.core_engine.type_hints import EntityName, ProcessingStatus, SubmissionResult
from dve.metadata_parser.models import DatasetSpecification, EntitySpecification
from dve.parser.file_handling import open_stream, resolve_location
from dve.parser.file_handling.service import get_file_stem
from dve.parser.type_hints import Extension, Location


class AuditRecord(BaseModel):
    """Record to add to audit table"""

    submission_id: str
    """Unique id of the submission"""
    time_updated: dt.datetime = Field(default_factory=dt.datetime.now)
    """The timestamp the record was added to the table"""

    @computed_field(return_type=dt.date)  # type: ignore
    @property
    def date_updated(self):
        """Add date_updated from time_updated value"""
        return self.time_updated.date()  # pylint: disable=E1101


class SubmissionInfoMismatchWarning(UserWarning):
    """Emitted when the submission info does not match the filename."""


class SubmissionInfo(AuditRecord):
    """Submission metadata"""

    dataset_id: str
    """The dataset that the submission relates to."""
    file_name: str
    """The name of the submitted file."""
    file_extension: str
    """The extension of the file received."""
    submission_method: Optional[str] = None  # type: ignore
    """The method that the file was submitted"""
    submitting_org: Optional[str] = None  # type: ignore
    """The organisation who submitted the file."""
    reporting_period_start: Optional[str] = None  # type: ignore
    """The start of the reporting period the submission relates to."""
    reporting_period_end: Optional[str] = None  # type: ignore
    """The end of the reporting period the submission relates to."""
    file_size: Optional[int] = None  # type: ignore
    """The size (in bytes) of the file received."""
    datetime_received: Optional[dt.datetime] = None  # type: ignore
    """The datetime the file was received."""

    @field_validator("file_extension")
    def _ensure_just_file_stem(
        cls, extension: str, info: ValidationInfo  # pylint: disable=W0613
    ):  # pylint: disable=no-self-argument
        return extension.rsplit(".", 1)[-1]

    @property
    def file_name_with_ext(self):
        """Return file name with extension."""
        if self.file_extension:
            return f"{self.file_name}.{self.file_extension}"
        return self.file_name

    @classmethod
    def from_metadata_file(cls, submission_id: str, metadata_uri: Location):
        """Create a submission metadata instance from DVE metadata file."""
        metadata_uri = resolve_location(metadata_uri)
        with open_stream(metadata_uri, "r", "utf-8") as stream:
            try:
                metadata_dict: dict[str, Any] = json.load(stream)
            except json.JSONDecodeError as exc:
                raise ValueError(f"File found at {metadata_uri!r} is not valid JSON") from exc

        if isinstance(metadata_dict, list):
            raise ValueError(f"File found at {metadata_uri!r} is not a JSON mapping")

        if not metadata_dict.get("file_name"):
            metadata_dict["file_name"] = get_file_stem(metadata_uri)

        return cls(submission_id=submission_id, **metadata_dict)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SubmissionInfo):
            raise NotImplementedError("Unable to determine equality if not a SubmissionInfo object")
        _exclude = ["date_updated", "time_updated"]
        return {k: v for k, v in self.model_dump().items() if k not in _exclude} == {
            k: v for k, v in other.model_dump().items() if k not in _exclude
        }


class EntityStatisticRecord(AuditRecord, validate_assignment=True):
    """Entity level statistics"""

    entity_name: str
    """Name of the entity the stats are associated with"""
    number_of_submitted_records: int
    """Number of records within the associated entity after file transformation"""
    number_of_records_projected: int = 0
    """Number of records remaining within the associated entity post business rules filtering"""

    @computed_field(return_type=int)  # type: ignore
    @property
    def total_number_of_records_rejected(self):
        """
        Return the difference between number of records submitted vs the number of records remaining
        in an entity post business rules filtering.
        """
        return self.number_of_submitted_records - self.number_of_records_projected


class SubmissionStatisticsRecord(AuditRecord):
    """Record detailing key metrics from dve processing"""

    number_submission_rejections: Optional[int]
    """Number of submission rejections raised following validation"""
    number_record_rejections: Optional[int]
    """Number of record rejections raised following validation"""
    number_warnings: Optional[int]
    """Number of warnings raised following validation"""

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SubmissionStatisticsRecord):
            raise NotImplementedError(
                "Unable to determine equality if not a SubmissionStatisticsRecord object"
            )  # pylint: disable=line-too-long
        _exclude = ["date_updated", "time_updated"]
        return {k: v for k, v in self.model_dump().items() if k not in _exclude} == {
            k: v for k, v in other.model_dump().items() if k not in _exclude
        }


class TransferRecord(AuditRecord):
    """A record detailing extracts sent following dve processing"""

    report_name: str
    """The type of extract sent"""
    transfer_id: str
    """The DPS transfer id for the extract sent"""
    transfer_method: Optional[str] = None
    """What transfer mechanism was used to send the extract"""
    recipient: Optional[str] = None
    """The recipient of the extract"""


class ProcessingStatusRecord(AuditRecord):
    """A record detailing what phase of processing a submission is"""

    processing_status: ProcessingStatus
    """The processing status of the submission"""
    job_run_id: Optional[int] = None
    """The run id of the databricks job used to process the submission"""
    submission_result: Optional[SubmissionResult] = None
    """Whether the file validation was a success or failure"""


class EngineRun(BaseModel):
    """The parameters needed to execute a core engine pipeline run
    Basic level of validation
    """

    submission_id: UUID4 = Field(default_factory=uuid.uuid4)
    dataset_config_path: Path
    output_prefix: Path = Path("./output")

    # TODO: What if we want to set an alt/override output prefix
    #  and not have the submission_id appended to it?
    @field_validator("output_prefix")
    def _set_output_path(cls, prefix, info: ValidationInfo):  # pylint: disable=E0213
        v_id = info.data.get("submission_id")
        if v_id:
            return os.path.join(prefix, str(v_id))
        return prefix


class EngineRunValidation(EngineRun):
    """The parameters needed to execute a core engine pipeline run
    Additional validation for paths which point to valid files or directories
    """

    dataset_config_path: FilePath


class ConcreteEntity(EntitySpecification, arbitrary_types_allowed=True):
    """An entity which has a configured reader and (possibly) a key field."""

    reader_config: dict[Extension, ReaderConfig]
    """A reader configuration for the entity."""
    key_field: Optional[str] = None
    """An optional key field to use for the entity."""
    reporting_fields: Optional[list[str]] = None

    @field_validator("reporting_fields", mode="before")
    @classmethod
    def _ensure_list(
        cls, value: Optional[str], info: ValidationInfo  # pylint: disable=W0613
    ) -> Optional[list[str]]:
        """Ensure the reporting fields are a list."""
        if value is None:
            return None
        return value if isinstance(value, list) else [value]


class ConcreteDatasetSpecification(DatasetSpecification):
    """A dataset with concrete entities."""

    datasets: MutableMapping[EntityName, ConcreteEntity]  # type: ignore
    """Datasets which can be read from the input files."""
