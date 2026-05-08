from __future__ import annotations

import asyncio
import contextlib
import sys
from pathlib import Path

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from deribit_vol_feed.config import Settings, load_settings


async def ensure_topics(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    await admin.start()
    try:
        existing_topics = await admin.list_topics()
        topics = [
            NewTopic(
                name=settings.vol_state_topic,
                num_partitions=settings.vol_topic_partitions,
                replication_factor=settings.topic_replication_factor,
                topic_configs={"cleanup.policy": "compact"},
            ),
            NewTopic(
                name=settings.vol_delta_topic,
                num_partitions=settings.vol_topic_partitions,
                replication_factor=settings.topic_replication_factor,
                topic_configs={
                    "cleanup.policy": "delete",
                    "retention.ms": str(settings.vol_delta_retention_ms),
                },
            ),
        ]
        missing_topics = [topic for topic in topics if topic.name not in existing_topics]
        if missing_topics:
            with contextlib.suppress(TopicAlreadyExistsError):
                await admin.create_topics(missing_topics)
        refreshed_topics = await admin.list_topics()
        still_missing = sorted(topic.name for topic in topics if topic.name not in refreshed_topics)
        if still_missing:
            joined = ", ".join(still_missing)
            raise RuntimeError(f"Missing required topics after setup: {joined}")
    finally:
        await admin.close()


def main() -> None:
    asyncio.run(ensure_topics(load_settings()))


if __name__ == "__main__":
    main()
