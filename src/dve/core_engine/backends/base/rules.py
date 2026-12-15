"""Base implementation of the different step types."""

import logging
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Iterable, Iterator
from typing import Any, ClassVar, Generic, NoReturn, Optional, TypeVar
from uuid import uuid4

from typing_extensions import Literal, Protocol, get_type_hints

from dve.common.error_utils import (
    BackgroundMessageWriter,
    dump_feedback_errors,
    dump_processing_errors,
    get_feedback_errors_uri,
)
from dve.core_engine.backends.base.core import get_entity_type
from dve.core_engine.backends.base.types import Entities
from dve.core_engine.backends.exceptions import render_error
from dve.core_engine.backends.metadata.rules import (
    AbstractStep,
    Aggregation,
    AntiJoin,
    CacheEntity,
    ColumnAddition,
    ColumnRemoval,
    ConfirmJoinHasMatch,
    CopyEntity,
    DeferredFilter,
    EntityRemoval,
    GroupIdentification,
    HeaderJoin,
    ImmediateFilter,
    InnerJoin,
    LeftJoin,
    Notification,
    OneToOneJoin,
    OrphanIdentification,
    ParentMetadata,
    RenameEntity,
    Rule,
    RuleMetadata,
    SelectColumns,
    SemiJoin,
    TableUnion,
)
from dve.core_engine.backends.types import EntityType, StageSuccessful
from dve.core_engine.configuration.v1.hierarchy import EntityHierarchy, HierarchyNode
from dve.core_engine.constants import RECORD_INDEX_COLUMN_NAME
from dve.core_engine.exceptions import CriticalProcessingError
from dve.core_engine.loggers import get_logger
from dve.core_engine.message import FeedbackMessage
from dve.core_engine.templating import template_object
from dve.core_engine.type_hints import URI, DVEStageName, EntityName, Messages, TemplateVariables

T_contra = TypeVar("T_contra", bound=AbstractStep, contravariant=True)
T = TypeVar("T", bound=AbstractStep)
# This needs to be defined outside the class since otherwise mypy expects
# BaseFileReader to be generic:
_StepFunctions = dict[type[T], "_UnboundStepFunction[T]"]
"""A convenience type indicating a mapping from config type to step method."""
Stage = Literal["Pre-filter", "Filter", "Post-filter"]
"""The name of a stage within a rule."""


class _UnboundStepFunction(Generic[T_contra], Protocol):  # pylint: disable=too-few-public-methods
    """A generic step function."""

    @staticmethod
    def __call__(  # pylint: disable=bad-staticmethod-argument
        self: "BaseStepImplementations",  # This is the protocol for an _unbound_ method.
        entities: Entities,
        *,
        config: T_contra,
    ) -> Messages: ...


class BaseStepImplementations(Generic[EntityType], ABC):  # pylint: disable=too-many-public-methods
    """An abstract implementation of the transformation rules."""

    __step_functions__: ClassVar[_StepFunctions] = {}
    """
    A dictionary mapping step config type to the method implementing the
    step.

    This is set and populated in `__init_subclass__` by identifying methods
    based on their config type.

    """

    __entity_type__: ClassVar[type[EntityType]]  # type: ignore
    """
    The entity type that the steps are implemented for.

    This will be populated from the generic annotation at class creation time.

    """
    __stage_name__: DVEStageName = "business_rules"
    """
    The name of the business rules DVE stage for use in auditing and logging
    """

    def __init_subclass__(cls, *_, **__) -> None:
        """When this class is subclassed, create and populate the `__step_functions__`
        class variable for the subclass.

        """
        cls.__step_functions__ = {}

        # Set entity type from parent class subscript.
        if cls is not BaseStepImplementations:
            cls.__entity_type__ = get_entity_type(cls, "BaseStepImplementations")

        for method_name in dir(cls):
            if method_name.startswith("_"):
                continue

            method = getattr(cls, method_name, None)
            if method is None or not callable(method):
                continue

            type_hints = get_type_hints(method)
            if set(type_hints.keys()) != {"entities", "config", "return"}:
                continue
            config_type = type_hints["config"]
            if not issubclass(config_type, AbstractStep):
                continue
            cls.__step_functions__[config_type] = method  # type: ignore

    def __init__(  # pylint: disable=unused-argument
        self,
        logger: Optional[logging.Logger] = None,
        **kwargs: Any,
    ):
        self.logger = logger or get_logger(type(self).__name__)
        """The `logging.Logger instance for the data contract config."""

    @classmethod
    @abstractmethod
    def register_udfs(cls, **kwargs):
        """Method to register all custom dve functions for use during business rules application"""
        raise NotImplementedError()

    def add_record_index(self, entity: EntityType, **kwargs) -> EntityType:
        """Add a record index to the entity"""
        raise NotImplementedError(f"add_record_index not implemented in {self.__class__}")

    def drop_record_index(self, entity: EntityType) -> EntityType:
        """Drop a unique row id field to an entity"""
        raise NotImplementedError(f"drop_record_index not implemented in {self.__class__}")

    @classmethod
    def _raise_notimplemented_error(
        cls, config_type: type[AbstractStep], source: Exception
    ) -> NoReturn:
        """Raise a `NotImplementedError` from a provided error."""
        raise NotImplementedError(
            f"Backend {cls.__name__} does not have an implementation for step type "
            + config_type.__name__
        ) from source

    @staticmethod
    def _step_metadata_to_location(step_metadata: "AbstractStep") -> str:
        """Convert a step definition to a location string."""
        if step_metadata.parent is None:
            return f"transformations (step: {step_metadata})"

        if isinstance(step_metadata.parent.rule, str):
            rule_name = step_metadata.parent.rule
        else:
            rule_name = step_metadata.parent.rule.name

        index = step_metadata.parent.index
        step_id = step_metadata.id
        return f"transformations (rule: {rule_name}; step: {index}; id: {step_id})"

    def _handle_rule_error(self, error: Exception, config: AbstractStep) -> Messages:
        """Log an error and create appropriate error messages."""
        return render_error(error, self._step_metadata_to_location(config), self.logger)

    def evaluate(self, entities, *, config: AbstractStep) -> tuple[Messages, StageSuccessful]:
        """Evaluate a step definition, applying it to the entities."""
        config_type = type(config)
        success = True
        try:
            try:
                method = self.__step_functions__[config_type]
            except KeyError as err:
                self._raise_notimplemented_error(config_type, err)

            try:
                messages = method(self, entities, config=config)
            except NotImplementedError as err:
                self._raise_notimplemented_error(config_type, err)
        except Exception as err:  # pylint: disable=broad-except
            success = False
            messages = self._handle_rule_error(err, config)
        else:
            for message in messages:
                if not message.is_critical:
                    continue

                if success:
                    success = False
                    msg = f"Critical failure in rule {self._step_metadata_to_location(config)}"
                    self.logger.exception(msg)
                self.logger.error(str(message))

        return messages, success

    @abstractmethod
    def add(self, entities: Entities, *, config: ColumnAddition) -> Messages:
        """A transformation step which adds a column to an entity."""
        raise NotImplementedError

    @abstractmethod
    def remove(self, entities: Entities, *, config: ColumnRemoval) -> Messages:
        """A transformation step which removes a column from an entity."""
        raise NotImplementedError

    @abstractmethod
    def select(self, entities: Entities, *, config: SelectColumns) -> Messages:
        """A transformation step which selects columns from an entity."""

    @abstractmethod
    def group_by(self, entities: Entities, *, config: Aggregation) -> Messages:
        """A transformation step which performs an aggregation on an entity."""

    def copy(self, entities: Entities, *, config: CopyEntity) -> Messages:
        """A transformation step which copies an entity."""
        entities[config.new_entity_name] = entities[config.entity_name]
        return []

    def remove_entity(self, entities: Entities, *, config: EntityRemoval) -> Messages:
        """A transformation step which removes an entity."""
        entity_names = config.entity_name
        if not isinstance(entity_names, list):
            entity_names = [entity_names]

        for entity_name in entity_names:
            try:
                del entities[entity_name]
            except KeyError:
                pass
        return []

    def remove_entities(self, entities: Entities, *, config: EntityRemoval) -> Messages:
        """A transformation step which removes multiple entities."""
        return self.remove_entity(entities, config=config)

    def rename_entity(self, entities: Entities, *, config: RenameEntity) -> Messages:
        """A transformation step which renames an entity."""
        entities[config.new_entity_name] = entities[config.entity_name]
        del entities[config.entity_name]
        return []

    def has_match(self, entities: Entities, *, config: ConfirmJoinHasMatch) -> Messages:
        """Add a boolean column to a source entity, indicating whether it matches
        a target for the given condition.

        This may not be implemented by some backends.

        """
        raise NotImplementedError

    @abstractmethod
    def left_join(self, entities: Entities, *, config: LeftJoin) -> Messages:
        """Perform a left join from a source entity to a target table, updating
        the source entity or creating a new joined entity.

        """
        raise NotImplementedError

    @abstractmethod
    def inner_join(self, entities: Entities, *, config: InnerJoin) -> Messages:
        """Perform an inner join from a source entity to a target table, updating
        the source entity or creating a new joined entity.

        """
        raise NotImplementedError

    def one_to_one_join(self, entities: Entities, *, config: OneToOneJoin) -> Messages:
        """Perform a join from a source entity to a target table, updating
        the source entity or creating a new joined entity.

        This will be a left join that enforces a one-to-one relationship.

        This may not be implemented by some backends.

        """
        raise NotImplementedError

    @abstractmethod
    def semi_join(self, entities: Entities, *, config: SemiJoin) -> Messages:
        """Perform a semi join from a source entity to a target table, updating
        the source entity or creating a new joined entity.

        """

    @abstractmethod
    def anti_join(self, entities: Entities, *, config: AntiJoin) -> Messages:
        """Perform an anti join from a source entity to a target table, updating
        the source entity or creating a new joined entity.

        """

    def join_header(self, entities: Entities, *, config: HeaderJoin) -> Messages:
        """Add a 'header' entity to each row in the source entity. The header entity
        must contain only a single record.

        This may not be implemented by some backends.

        """
        raise NotImplementedError

    @abstractmethod
    def identify_orphans(self, entities: Entities, *, config: OrphanIdentification) -> Iterable:
        """Identify records in an entity which don't have at least one corresponding
        match in the target. A new boolean column will be added to `entity` ('IsOrphaned')
        indicating whether the condition matched.

        If there is already an 'IsOrphaned' column in the entity, this will be set to the
        logical OR of its current value and the value it would have been set to otherwise.

        This may not be implemented by some backends.

        """
        raise NotImplementedError

    @abstractmethod
    def check_mandatory_group(self, entities: Entities, *, config: GroupIdentification) -> Iterator:
        """
        Check that a mandatory key in an entity has at least one valid entry in the all the child
        entities.
        """
        raise NotImplementedError

    @abstractmethod
    def union(self, entities: Entities, *, config: TableUnion) -> Messages:
        """Union two entities together, taking the columns from each by name.

        Where columns have the same name, they must be the same type or coerceable.
        Where column casing differs, the casing from the `source` entity will be kept.

        Column order will be preserved, with columns from `source` taken first and extra
        columns in `target` added in order afterwards.

        """
        raise NotImplementedError

    @abstractmethod
    def cache_entity(self, entities: Entities, *, config: CacheEntity):
        """Store the materialised query in memory and update entity to query directly.
        If the entity is already cached, the new cache should be created first, then the old one
        removed as part of the function (in case the newer cache depends on the older one)."""
        raise NotImplementedError()

    @abstractmethod
    def filter(self, entities: Entities, *, config: ImmediateFilter) -> Messages:
        """Filter an entity immediately, and do not emit any messages.

        The synchronised filter stage will be implemented separately.

        """
        raise NotImplementedError

    @abstractmethod
    def notify(self, entities: Entities, *, config: Notification) -> Messages:
        """Emit a notification based on an expression. Where the expression is truthy,
        a nofication should be emitted according to the reporting config.

        This is not intended to be used directly, but is used in the implementation of
        the sync filters.

        """

    @abstractmethod
    def create_record_tracker_entity_from_iterable(self, records: Iterable[int]) -> EntityType:
        """Helper method to create an entity from a list of record indexes for
        use with the group rejections phase."""

    def identify_and_remove_orphans(
        self,
        working_directory: URI,
        entities: Entities,
        entity_hierarchy: EntityHierarchy,
        key_fields: Optional[dict[str, list[str]]] = None,
    ) -> tuple[Messages, dict[EntityName, bool]]:
        """
        Identifies and removes orphan records by traversing the EntityHierarchy object.
        An orphan is a child record whose parent FK does not exist in the parent entity.
        Processes recursively: removes orphans at each level, then processes children.
        """

        def process_node(node: HierarchyNode) -> bool:
            """Identify orphans and remove in a given node"""
            issues_found: bool = False
            if node.parent_entity is None:
                return issues_found

            self.logger.info(f"Checking for orphan records in {node.entity_name}")

            join_expr = " AND ".join(
                f"{node.parent_entity}.{k} = {node.entity_name}.{v}"
                for k, v in node.join_fields.items()
            )
            location = list(node.join_fields.values())[0]
            with BackgroundMessageWriter(
                working_directory=working_directory,
                dve_stage=self.__stage_name__,
                key_fields=key_fields,
                logger=self.logger,
            ) as msg_writer:
                _orph_records = self.identify_orphans(
                    entities=entities,
                    config=OrphanIdentification(
                        id=list(node.join_fields.values())[0],
                        entity_name=node.entity_name,
                        target_name=node.parent_entity,
                        join_condition=join_expr,
                    ),
                )
                _messages = [
                    FeedbackMessage(
                        entity=node.entity_name,
                        record=record,  # type: ignore
                        error_location=location,
                        error_message=template_object(node.missing_parent_id_error_message, record),
                        failure_type="record",
                        error_type="record",
                        error_code=node.missing_parent_id_error_code,
                        reporting_field=location,
                        category="Parent Missing",
                    )
                    for record in _orph_records
                ]
                msg_writer.write_queue.put(_messages)

            self.cache_entity(entities, config=CacheEntity(entity_name=node.entity_name))

            _orph_count = len(_messages)

            self.logger.info(
                f"Found {_orph_count} orphan records between {node.entity_name} and {node.parent_entity}"  # pylint: disable=C0301
            )

            return _orph_count > 0

        entity_issues_found: dict[EntityName, bool] = {}

        for tree in entity_hierarchy.entity_trees.values():
            for node in tree.iterate_root_down():
                entity_issues_found[node.entity_name] = process_node(node)

        return [], entity_issues_found

    def identify_and_remove_missing_mandatory_groups(
        self,
        working_directory: URI,
        entities: Entities,
        entity_hierarchy: EntityHierarchy,
        key_fields: Optional[dict[str, list[str]]] = None,
    ) -> tuple[Messages, dict[EntityName, bool]]:
        """
        Identify that an entity with a mandatory key has at least one valid child record.
        """

        def process_node(node: HierarchyNode) -> bool:
            """Identify at least one valid child for a mandatory entity at a given node."""
            immediate_children: list[HierarchyNode] = node.get_descendents(only_immediate=True)

            if not immediate_children or all(not child.mandatory for child in immediate_children):
                return False

            with BackgroundMessageWriter(
                working_directory=working_directory,
                dve_stage=self.__stage_name__,
                key_fields=key_fields,
                logger=self.logger,
            ) as msg_writer:
                affected_record_indexes: set = set()
                for child in immediate_children:
                    if not child.mandatory:
                        continue
                    self.logger.info(
                        f"Identifying that entity `{node.entity_name}` has at least 1 valid child record in mandatory child {child.entity_name}"  # pylint: disable=C0301
                    )

                    join_expr = " AND ".join(
                        f"{node.entity_name}.{k} = {child.entity_name}.{v}"
                        for k, v in child.join_fields.items()
                    )

                    location = next(iter(child.join_fields.values()))
                    missing_children_records = self.check_mandatory_group(
                        entities=entities,
                        config=GroupIdentification(
                            entity_name=node.entity_name,
                            target_name=child.entity_name,
                            join_condition=join_expr,
                        ),
                    )
                    _messages = [
                        FeedbackMessage(
                            entity=node.entity_name,
                            record=record,  # type: ignore
                            error_location=location,
                            error_message=template_object(
                                child.no_valid_records_error_message, record
                            ),
                            failure_type="record",
                            error_type="record",
                            error_code=child.no_valid_records_error_code,
                            reporting_field=location,
                            category="Children missing",
                        )
                        for record in missing_children_records
                    ]
                    msg_writer.write_queue.put(_messages)

                    affected_record_indexes.update(
                        {msg.record[RECORD_INDEX_COLUMN_NAME] for msg in _messages}  # type: ignore
                    )

            if not affected_record_indexes:
                return False

            # create rel out of all record_indexes
            tracker = self.create_record_tracker_entity_from_iterable(affected_record_indexes)

            tracker_name = f"tracker_{node.entity_name}"

            entities[tracker_name] = tracker

            self.anti_join(
                entities,
                config=AntiJoin(
                    entity_name=node.entity_name,
                    target_name=tracker_name,
                    join_condition=f"{node.entity_name}.{RECORD_INDEX_COLUMN_NAME} = {tracker_name}.{RECORD_INDEX_COLUMN_NAME}",  # pylint: disable=C0301
                ),
            )

            self.cache_entity(entities, config=CacheEntity(entity_name=node.entity_name))

            _no_valid_child_records: int = self.get_entity_count(entities[tracker_name])

            self.logger.info(
                f"Found {_no_valid_child_records} records with no valid children in {node.entity_name}."  # pylint: disable=C0301
            )
            del entities[tracker_name]

            return True

        entity_issues_found: dict[EntityName, bool] = {}

        for tree in entity_hierarchy.entity_trees.values():
            for node in tree.iterate_lowest_descendent_up():
                result = process_node(node)
                if result:
                    entity_issues_found[node.entity_name] = result

        return [], entity_issues_found

    # pylint: disable=R0912,R0914
    def apply_sync_filters(
        self,
        working_directory: URI,
        entities: Entities,
        *filters: DeferredFilter,
        key_fields: Optional[dict[str, list[str]]] = None,
    ) -> tuple[URI, StageSuccessful]:
        """Apply the synchronised filters, emitting appropriate error messages for any
        records which do not meet the conditions.

        Any records which have emitted a record-level error should be removed _after_
        **all** filter conditions have been evaluated and appropriate messages emitted
        for that entity.

        """
        filters_by_entity: dict[EntityName, list[DeferredFilter]] = defaultdict(list)
        feedback_errors_uri = get_feedback_errors_uri(working_directory, self.__stage_name__)
        for rule in filters:
            filters_by_entity[rule.entity_name].append(rule)

        with BackgroundMessageWriter(
            working_directory=working_directory,
            dve_stage=self.__stage_name__,
            key_fields=key_fields,
            logger=self.logger,
        ) as msg_writer:
            for entity_name, filter_rules in filters_by_entity.items():
                self.logger.info(f"Applying filters to {entity_name}")
                entity = entities[entity_name]

                filter_column_names: list[str] = []
                unmodified_entities = {entity_name: entity}
                modified_entities = {entity_name: entity}

                for rule in filter_rules:
                    self.logger.info(f"Applying filter {rule.reporting.code}")
                    if rule.reporting.emit == "record_failure":
                        column_name = f"filter_{uuid4().hex}"
                        filter_column_names.append(column_name)
                        temp_messages, success = self.evaluate(
                            modified_entities,
                            config=ColumnAddition(
                                entity_name=entity_name,
                                column_name=column_name,
                                expression=rule.expression,
                                parent=rule.parent,
                            ),
                        )
                        if not success:
                            processing_errors_uri = dump_processing_errors(
                                working_directory,
                                self.__stage_name__,
                                [
                                    CriticalProcessingError(
                                        "Issue occurred while applying filter logic",
                                        messages=[
                                            msg.error_message  # type: ignore
                                            for msg in temp_messages
                                            if msg.error_message
                                        ],
                                    )
                                ],
                            )
                            return processing_errors_uri, False
                        if temp_messages:
                            msg_writer.write_queue.put(temp_messages)

                        temp_messages, success = self.evaluate(
                            modified_entities,
                            config=Notification(
                                entity_name=entity_name,
                                expression=f"NOT {column_name}",
                                excluded_columns=filter_column_names,
                                reporting=rule.reporting,
                                parent=rule.parent,
                                error_if_expression_null=True,
                            ),
                        )
                        if not success:
                            processing_errors_uri = dump_processing_errors(
                                working_directory,
                                self.__stage_name__,
                                [
                                    CriticalProcessingError(
                                        "Issue occurred while generating FeedbackMessages",
                                        messages=[
                                            msg.error_message  # type: ignore
                                            for msg in temp_messages
                                        ],
                                    )
                                ],
                            )
                            return processing_errors_uri, False
                        if temp_messages:
                            msg_writer.write_queue.put(temp_messages)
                        self.logger.info(
                            f"Filter {rule.reporting.code} found {len(temp_messages)} issues"
                        )

                    else:
                        temp_messages, success = self.evaluate(
                            unmodified_entities,
                            config=Notification(
                                entity_name=entity_name,
                                expression=f"NOT ({rule.expression})",
                                reporting=rule.reporting,
                                parent=rule.parent,
                                error_if_expression_null=True,
                            ),
                        )
                        if not success:
                            processing_errors_uri = dump_processing_errors(
                                working_directory,
                                self.__stage_name__,
                                [
                                    CriticalProcessingError(
                                        "Issue occurred while generating FeedbackMessages",
                                        messages=[
                                            msg.error_message  # type: ignore
                                            for msg in temp_messages
                                        ],
                                    )
                                ],
                            )
                            return processing_errors_uri, False
                        if temp_messages:
                            msg_writer.write_queue.put(temp_messages)

                        self.logger.info(
                            f"Filter {rule.reporting.code} found {len(temp_messages)} issues"
                        )

                if filter_column_names:
                    self.logger.info(
                        f"Filtering records from entity {entity_name} for error code {rule.reporting.code}"  # pylint: disable=line-too-long
                    )
                    success_condition = " AND ".join(
                        [f"({c_name} IS NOT NULL AND {c_name})" for c_name in filter_column_names]
                    )
                    temp_messages, success = self.evaluate(
                        modified_entities,
                        config=ImmediateFilter(
                            entity_name=entity_name,
                            expression=success_condition,
                            parent=ParentMetadata(
                                rule="FilterStageRecordLevelFilterApplication",
                                index=0,
                                stage="Sync",
                            ),
                        ),
                    )
                    if not success:
                        processing_errors_uri = dump_processing_errors(
                            working_directory,
                            self.__stage_name__,
                            [
                                CriticalProcessingError(
                                    "Issue occurred while filtering error records",
                                    messages=[
                                        msg.error_message for msg in temp_messages  # type: ignore
                                    ],
                                )
                            ],
                        )
                        return processing_errors_uri, False
                    if temp_messages:
                        msg_writer.write_queue.put(temp_messages)

                    for index, filter_column_name in enumerate(filter_column_names):
                        temp_messages, success = self.evaluate(
                            modified_entities,
                            config=ColumnRemoval(
                                entity_name=entity_name,
                                column_name=filter_column_name,
                                parent=ParentMetadata(
                                    rule="FilterStageRecordLevelFilterColumnRemoval",
                                    index=index,
                                    stage="Sync",
                                ),
                            ),
                        )
                        if not success:
                            processing_errors_uri = dump_processing_errors(
                                working_directory,
                                self.__stage_name__,
                                [
                                    CriticalProcessingError(
                                        "Issue occurred while generating FeedbackMessages",
                                        messages=[
                                            msg.error_message  # type: ignore
                                            for msg in temp_messages
                                        ],
                                    )
                                ],
                            )
                            return processing_errors_uri, False
                        if temp_messages:
                            msg_writer.write_queue.put(temp_messages)

                    entities.update(modified_entities)

        return feedback_errors_uri, True

    def apply_rules(
        self,
        working_directory: URI,
        entities: Entities,
        rule_metadata: RuleMetadata,
        key_fields: Optional[dict[str, list[str]]] = None,
    ) -> tuple[URI, bool]:
        """Create rule definitions from the metadata for a given dataset and evaluate
        the impact on the provided entities, returning a deque of messages and
        altering the entities in-place.

        """
        self.logger.info("Applying business rules")
        rules_and_locals: Iterable[tuple[Rule, TemplateVariables]]
        main_entities: list[EntityName] = [
            entity_name for entity_name in entities if not entity_name.startswith("refdata_")
        ]
        errors_uri = get_feedback_errors_uri(working_directory, self.__stage_name__)
        if rule_metadata.templating_strategy == "upfront":
            rules_and_locals = []
            for rule, local_variables in rule_metadata:
                rules_and_locals.append(
                    (
                        rule.template(
                            local_variables, global_variables=rule_metadata.global_variables
                        ),
                        {},
                    )
                )
        else:
            rules_and_locals = rule_metadata

        pre_sync_messages: Messages = []
        self.logger.info("Applying pre-sync steps")
        for rule, local_variables in rules_and_locals:
            for step in rule.pre_sync_steps:
                if rule_metadata.templating_strategy == "runtime":
                    step = step.template(
                        local_variables, global_variables=rule_metadata.global_variables
                    )

                stage_messages, success = self.evaluate(entities, config=step)
                # if failure, write out processing issues and all prior messages (so nothing lost)
                if not success:
                    processing_errors_uri = dump_processing_errors(
                        working_directory,
                        self.__stage_name__,
                        [
                            CriticalProcessingError(
                                "Issue occurred while applying pre filter steps",
                                messages=[
                                    msg.error_message for msg in stage_messages  # type: ignore
                                ],
                            )
                        ],
                    )
                    if pre_sync_messages:
                        dump_feedback_errors(
                            working_directory, self.__stage_name__, pre_sync_messages
                        )

                    return processing_errors_uri, False
                # if not a failure, ensure we keep track of any informational messages
                pre_sync_messages.extend(stage_messages)
            # if all successful, ensure we write out all informational messages
            if pre_sync_messages:
                dump_feedback_errors(working_directory, self.__stage_name__, pre_sync_messages)
        post_sync_cache_config = CacheEntity(id="cache prior to filters", entity_name=main_entities)
        _ = self.evaluate(entities, config=post_sync_cache_config)
        sync_steps = []
        for rule, local_variables in rules_and_locals:
            for step in rule.sync_filter_steps:
                if rule_metadata.templating_strategy == "runtime":
                    step = step.template(
                        local_variables, global_variables=rule_metadata.global_variables
                    )
                sync_steps.append(step)

        # error writing handled in apply_sync_filters
        errors_uri, success = self.apply_sync_filters(
            working_directory, entities, *sync_steps, key_fields=key_fields
        )
        if not success:
            return errors_uri, False

        post_sync_messages: Messages = []
        self.logger.info("Applying post-sync steps")

        self.logger.info("Applying post-sync steps")

        for rule, local_variables in rules_and_locals:
            for step in rule.post_sync_steps:
                if rule_metadata.templating_strategy == "runtime":
                    step = step.template(
                        local_variables, global_variables=rule_metadata.global_variables
                    )

                stage_messages, success = self.evaluate(entities, config=step)
                if not success:
                    processing_errors_uri = dump_processing_errors(
                        working_directory,
                        self.__stage_name__,
                        [
                            CriticalProcessingError(
                                "Issue occurred while applying post filter steps",
                                messages=[
                                    msg.error_message for msg in stage_messages  # type: ignore
                                ],
                            )
                        ],
                    )
                    if post_sync_messages:
                        dump_feedback_errors(
                            working_directory, self.__stage_name__, post_sync_messages
                        )

                    return processing_errors_uri, False
                # if not a failure, ensure we keep track of any informational messages
                post_sync_messages.extend(stage_messages)
            # if all successful, ensure we write out all informational messages
            if post_sync_messages:
                dump_feedback_errors(working_directory, self.__stage_name__, post_sync_messages)
        return errors_uri, True

    def read_parquet(self, path: URI, **kwargs) -> EntityType:
        """Method to read parquet files"""
        raise NotImplementedError()

    def write_parquet(self, entity: EntityType, target_location: URI, **kwargs) -> URI:
        """Method to write parquet files"""
        raise NotImplementedError()

    def filter_data_contract_record_rejections(
        self,
        working_directory: URI,
        entity: EntityType,
        entity_name: EntityName,
        **kwargs,
    ):
        """Method to filter out record rejection errors from the data contract for a given entity"""
        raise NotImplementedError()

    @staticmethod
    def get_entity_count(entity: EntityType) -> int:
        """Method to get count of records in entity"""
        raise NotImplementedError()

    def _remove_cached_artifact(self, entities: Entities, entity_name: EntityName):
        """Delete artifact in memory and clear from the entity cache keeping track.
        This should not be used directly as removing artifacts from memory, may lead to some
        entities being unable to be processed as their execution plans depend on these artifacts."""
        raise NotImplementedError()

    def clear_entity_cache(self, entities: Entities):
        """Helper method to remove all artifacts and cache trackers at end of processing."""
        entities_to_remove: list[EntityName] = list(
            entities._entity_cache_tracker  # pylint: disable=W0212
        )
        for entity_name in entities_to_remove:
            self._remove_cached_artifact(entities, entity_name)

    @abstractmethod
    def cleanup(self):
        """Method to define clean up activities which should be run after business rules steps"""
        raise NotImplementedError()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is not None:
                self.logger.exception("Exception occurred during business rules run")
        finally:
            self.cleanup()
