"""
OpenLineage source extending the upstream connector.

Since OpenMetadata 2.x the upstream connector resolves tables (incl. symlinks) and Kafka topics itself.
This source only changes the following behaviour:

- pipelines stay in the configured pipeline service: upstream moves them to a service per integration
  (e.g. ``spark_openlineage``) based on the jobType facet
- Kafka topics are also looked up by name in the configured ``dbServiceNames``: upstream only matches the event's
  broker exactly against the ``bootstrapServers`` of the messaging services, which fails if producers
  use a different listener or DNS name
- pipeline status is created from the event type and time: upstream creates none
- lineage edges carry the SQL facet as ``sqlQuery`` and the jobType facet in their description
- FAIL events are processed (for the pipeline status)
- Kafka is read up to the end offsets the partitions had when they were assigned, then the run stops: upstream
  stops only after ``sessionTimeout`` without any event, so it never finishes while producers keep sending,
  and ends without reading anything if joining the consumer group takes longer
"""
import json
import time
import traceback
from datetime import datetime
from typing import Iterable, Optional

from metadata.generated.schema.api.lineage.addLineage import AddLineageRequest
from metadata.generated.schema.entity.data.pipeline import Pipeline, PipelineStatus, StatusType
from metadata.generated.schema.entity.data.topic import Topic
from metadata.generated.schema.entity.services.connections.pipeline.openlineage.kafkaBrokerConfig import (
    Kafka as KafkaBrokerConfig,
)
from metadata.generated.schema.entity.services.ingestionPipelines.status import StackTraceError
from metadata.generated.schema.type.basic import SqlQuery, Timestamp
from metadata.ingestion.api.models import Either
from metadata.ingestion.api.steps import InvalidSourceException
from metadata.ingestion.models.pipeline_status import OMetaPipelineStatus
from metadata.ingestion.source.pipeline.openlineage import metadata as upstream_metadata
from metadata.ingestion.source.pipeline.openlineage.metadata import OpenlineageSource
from metadata.ingestion.source.pipeline.openlineage.models import EventType, OpenLineageEvent, TopicDetails
from metadata.utils import fqn
from metadata.utils.logger import ingestion_logger

from ingestion_contrib.ingestion.source.pipeline.openlineage_ext.utils import message_to_open_lineage_event

logger = ingestion_logger()

# Upstream parses Kafka messages with this module level function, which drops the eventTime needed for the pipeline
# status. Replace it with a variant keeping the eventTime (returns an OpenLineageEventExt).
upstream_metadata.message_to_open_lineage_event = message_to_open_lineage_event

# A run fails if it receives no event for this long before reaching the end offsets (at least sessionTimeout)
MIN_IDLE_SECONDS = 60


class OpenlineageExtSource(OpenlineageSource):
    @classmethod
    def _filter_event_by_types(cls, event: OpenLineageEvent, event_types: list[EventType]) -> Optional[OpenLineageEvent]:
        return super()._filter_event_by_types(event, [*event_types, EventType.FAIL])

    def _poll_kafka(self, broker: KafkaBrokerConfig) -> Iterable[OpenLineageEvent]:
        consumer = self.client
        # (first, end) offset per partition when it was assigned
        watermarks: dict[tuple[str, int], tuple[int, int]] = {}
        idle_limit = max(broker.sessionTimeout or 0, MIN_IDLE_SECONDS)
        last_event = time.monotonic()
        try:
            while True:
                assignment = consumer.assignment()
                for partition in assignment:
                    key = (partition.topic, partition.partition)
                    if key not in watermarks:
                        watermarks[key] = consumer.get_watermark_offsets(partition, timeout=10)
                if assignment and all(
                    self._read_offset(consumer, position, watermarks) >= watermarks[(position.topic, position.partition)][1]
                    for position in consumer.position(assignment)
                ):
                    logger.info(f"Read all events up to the end offsets {watermarks}")
                    return

                message = consumer.poll(timeout=broker.poolTimeout)
                if message is None or message.error():
                    if message is not None:
                        logger.warning(f"Kafka consumer error: {message.error()}")
                    if time.monotonic() - last_event > idle_limit:
                        raise InvalidSourceException(
                            f"No events for {idle_limit}s before reaching the end offsets {watermarks}, "
                            f"assigned partitions: {[p.partition for p in assignment]}"
                        )
                    continue

                last_event = time.monotonic()
                try:
                    event = self._filter_event_by_types(
                        message_to_open_lineage_event(json.loads(message.value())),
                        [EventType.COMPLETE, EventType.RUNNING, EventType.START],
                    )
                    if event:
                        yield event
                except Exception as exc:
                    logger.warning(f"Failed to parse OpenLineage event from Kafka message: {exc}")
                    logger.debug(traceback.format_exc())
                # commit the offset only once the event is processed (like upstream)
                consumer.store_offsets(message=message)
        finally:
            consumer.close()

    @staticmethod
    def _read_offset(consumer, position, watermarks: dict[tuple[str, int], tuple[int, int]]) -> int:
        """Offset up to which a partition has been read. Kafka reports no position while there is nothing to fetch."""
        if position.offset >= 0:
            return position.offset
        committed = consumer.committed([position], timeout=10)[0].offset
        return max(committed, watermarks[(position.topic, position.partition)][0])

    def _resolve_pipeline_service(self, pipeline_details: OpenLineageEvent) -> str:
        return self.context.get().pipeline_service

    def _get_topic_entity(self, topic_details: TopicDetails) -> Optional[Topic]:
        if self._find_service_fqn_by_broker(topic_details.broker_hostname):
            return super()._get_topic_entity(topic_details)

        for service_name in self.get_db_service_names() or []:
            topic = self.metadata.get_by_name(
                entity=Topic,
                fqn=fqn.build(metadata=self.metadata, entity_type=Topic, service_name=service_name,
                              topic_name=topic_details.name),
            )
            if topic:
                return topic

        logger.warning(f"Topic '{topic_details.name}' (broker {topic_details.broker_hostname}) not found in "
                       f"any messaging service of dbServiceNames {self.get_db_service_names()}")
        return None

    def yield_pipeline_lineage_details(self, pipeline_details: OpenLineageEvent) -> Iterable[Either[AddLineageRequest]]:
        job = pipeline_details.job or {}
        facets = job.get("facets") or {}
        sql_query = (facets.get("sql") or {}).get("query")
        job_type = facets.get("jobType") or {}
        job_type_description = " ".join(
            part for part in (job_type.get("integration"), job_type.get("processingType"), job_type.get("jobType")) if part
        )

        for either in super().yield_pipeline_lineage_details(pipeline_details):
            details = either.right.edge.lineageDetails if either.right else None
            # pipeline-as-node edges carry no pipeline reference and are left untouched
            if details is not None and details.pipeline is not None:
                if sql_query:
                    details.sqlQuery = SqlQuery(sql_query)
                if job_type_description:
                    details.description = f"{job_type_description} job: {job.get('name')}"
            yield either

    def yield_pipeline_status(self, pipeline_details: OpenLineageEvent) -> Iterable[Either[OMetaPipelineStatus]]:
        pipeline_name = self.get_pipeline_name(pipeline_details)
        try:
            event_time = datetime.fromisoformat(getattr(pipeline_details, "event_time"))
            pipeline_status = PipelineStatus(
                executionStatus=StatusType.Failed if pipeline_details.event_type == EventType.FAIL else StatusType.Successful,
                timestamp=Timestamp(int(event_time.timestamp() * 1000)),
                taskStatus=[],
            )
            pipeline_fqn = fqn.build(
                metadata=self.metadata,
                entity_type=Pipeline,
                service_name=self.context.get().pipeline_service,
                pipeline_name=self.context.get().pipeline,
            )
            yield Either(right=OMetaPipelineStatus(pipeline_fqn=pipeline_fqn, pipeline_status=pipeline_status))
        except Exception as exc:
            yield Either(
                left=StackTraceError(
                    name=pipeline_name,
                    error=f"Wild error ingesting pipeline status {pipeline_name} - {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )
