from dataclasses import dataclass
from typing import Optional

from metadata.ingestion.source.pipeline.openlineage.models import OpenLineageEvent


@dataclass
class OpenLineageEventExt(OpenLineageEvent):
    """OpenLineage event keeping the event time, which the upstream model drops"""

    event_time: Optional[str] = None
