"""
Kafka Connect source with support for Debezium SQL Server topic names.

Since OpenMetadata 2.x the upstream connector resolves Debezium CDC lineage itself, but it expects topic names
of the form ``{topic.prefix}.{schema}.{table}`` (MySQL / Postgres). The Debezium SQL Server connector
(configured via ``database.names``) adds the database: ``{topic.prefix}.{database}.{schema}.{table}``, which
upstream fails to match ("No matching CDC topic found"), so no lineage is created.

This source only adds a fallback for that naming scheme; everything else is upstream behaviour.
"""
from typing import Optional

from metadata.generated.schema.entity.data.table import Table
from metadata.generated.schema.entity.data.topic import Topic
from metadata.ingestion.source.pipeline.kafkaconnect.client import apply_topic_routing_transforms
from metadata.ingestion.source.pipeline.kafkaconnect.metadata import KafkaconnectSource
from metadata.ingestion.source.pipeline.kafkaconnect.models import (
    ConnectorType,
    KafkaConnectDatasetDetails,
    KafkaConnectPipelineDetails,
)
from metadata.utils import fqn
from metadata.utils.logger import ingestion_logger

logger = ingestion_logger()


class KafkaConnectDebeziumSource(KafkaconnectSource):
    def _get_table_entity(
        self,
        pipeline_details: KafkaConnectPipelineDetails,
        dataset_details: KafkaConnectDatasetDetails,
    ) -> Optional[Table]:
        """
        Upstream falls back to a search across all database services by ``schema.table`` when the table
        is not found in the configured services. For connectors with ``database.names`` this can return a
        same-named table of a different database, so only tables of the connector's databases are accepted.
        """
        table = super()._get_table_entity(pipeline_details, dataset_details)
        databases = self._database_names(pipeline_details)
        if table is None or not databases:
            return table

        table_database = fqn.split(table.fullyQualifiedName.root)[1]
        if table_database.lower() not in {database.lower() for database in databases}:
            logger.warning(
                f"Ignoring table '{table.fullyQualifiedName.root}' for connector '{pipeline_details.name}': "
                f"its database is not one of database.names {databases}"
            )
            return None
        return table

    def _match_topic_to_dataset(
        self,
        dataset_details: KafkaConnectDatasetDetails,
        topic_entities_map: dict,
        pipeline_details: KafkaConnectPipelineDetails,
        database_server_name: Optional[str] = None,
        **kwargs,
    ) -> Optional[Topic]:
        matched_topic = super()._match_topic_to_dataset(
            dataset_details=dataset_details,
            topic_entities_map=topic_entities_map,
            pipeline_details=pipeline_details,
            database_server_name=database_server_name,
            **kwargs,
        )
        if matched_topic is not None or pipeline_details.conn_type != ConnectorType.SOURCE.value:
            return matched_topic

        for expected_topic in self._database_qualified_topic_names(
            dataset_details, pipeline_details, database_server_name
        ):
            for topic_name, topic_entity in topic_entities_map.items():
                if str(topic_name) == expected_topic:
                    logger.info(
                        f"Matched CDC dataset table '{dataset_details.table}' to database qualified topic '{topic_name}'"
                    )
                    return topic_entity
        return None

    @staticmethod
    def _database_names(pipeline_details: KafkaConnectPipelineDetails) -> list[str]:
        """Databases of a Debezium SQL Server connector (``database.names``), empty for any other connector"""
        config = pipeline_details.config or {}
        return [db.strip() for db in (config.get("database.names") or "").split(",") if db.strip()]

    @classmethod
    def _database_qualified_topic_names(
        cls,
        dataset_details: KafkaConnectDatasetDetails,
        pipeline_details: KafkaConnectPipelineDetails,
        database_server_name: Optional[str],
    ) -> list[str]:
        """Expected topic names ``{topic.prefix}.{database}.{schema}.{table}`` for every database in ``database.names``"""
        databases = cls._database_names(pipeline_details)
        if not (database_server_name and dataset_details.table and dataset_details.schema and databases):
            return []
        return [
            apply_topic_routing_transforms(
                f"{database_server_name}.{database}.{dataset_details.schema}.{dataset_details.table}",
                pipeline_details.config or {},
            )
            for database in databases
        ]
