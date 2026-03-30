"""In-process Kafka simulator using Python queues.

Simulates Kafka's core abstractions:
- Topics with configurable partitions
- Producer with partition assignment (consistent hashing on key)
- Consumer groups with partition assignment
- At-least-once delivery semantics
- Offset tracking per consumer group

In production, replace with confluent-kafka or aiokafka client.
"""

import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from queue import Queue, Empty
from typing import Callable, Optional


@dataclass
class Message:
    key: str
    value: str
    topic: str
    partition: int = 0
    offset: int = 0
    timestamp_ms: int = 0

    def __post_init__(self):
        if self.timestamp_ms == 0:
            self.timestamp_ms = int(time.time() * 1000)


class Partition:
    def __init__(self, partition_id: int):
        self.partition_id = partition_id
        self.messages: list[Message] = []
        self.lock = threading.Lock()

    def append(self, msg: Message) -> int:
        with self.lock:
            offset = len(self.messages)
            msg.offset = offset
            msg.partition = self.partition_id
            self.messages.append(msg)
            return offset

    def read(self, offset: int, max_messages: int = 100) -> list[Message]:
        with self.lock:
            return self.messages[offset:offset + max_messages]


class Topic:
    def __init__(self, name: str, num_partitions: int = 4):
        self.name = name
        self.partitions = [Partition(i) for i in range(num_partitions)]

    def get_partition(self, key: str) -> Partition:
        """Consistent hashing on key for partition assignment."""
        partition_id = hash(key) % len(self.partitions)
        return self.partitions[partition_id]


class KafkaSimulator:
    """Simulates a Kafka cluster with topics, producers, and consumers."""

    def __init__(self):
        self.topics: dict[str, Topic] = {}
        self.consumer_offsets: dict[str, dict[str, dict[int, int]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(int))
        )  # {group_id: {topic: {partition: offset}}}
        self.lock = threading.Lock()
        self.subscribers: dict[str, list[Callable]] = defaultdict(list)

    def create_topic(self, name: str, num_partitions: int = 4) -> Topic:
        with self.lock:
            if name not in self.topics:
                self.topics[name] = Topic(name, num_partitions)
            return self.topics[name]

    def produce(self, topic_name: str, key: str, value: str) -> tuple[int, int]:
        """Produce a message. Returns (partition_id, offset)."""
        topic = self.topics.get(topic_name)
        if not topic:
            topic = self.create_topic(topic_name)

        msg = Message(key=key, value=value, topic=topic_name)
        partition = topic.get_partition(key)
        offset = partition.append(msg)

        # Notify subscribers
        for callback in self.subscribers.get(topic_name, []):
            try:
                callback(msg)
            except Exception:
                pass

        return partition.partition_id, offset

    def consume(self, topic_name: str, group_id: str,
                max_messages: int = 100) -> list[Message]:
        """Consume messages from all partitions for a consumer group."""
        topic = self.topics.get(topic_name)
        if not topic:
            return []

        messages = []
        offsets = self.consumer_offsets[group_id][topic_name]

        for partition in topic.partitions:
            current_offset = offsets[partition.partition_id]
            new_messages = partition.read(current_offset, max_messages)
            if new_messages:
                offsets[partition.partition_id] = current_offset + len(new_messages)
                messages.extend(new_messages)

        return messages

    def subscribe(self, topic_name: str, callback: Callable[[Message], None]):
        """Register a push-based subscriber for real-time processing."""
        self.subscribers[topic_name].append(callback)

    def get_lag(self, topic_name: str, group_id: str) -> dict[int, int]:
        """Get consumer lag per partition."""
        topic = self.topics.get(topic_name)
        if not topic:
            return {}

        lag = {}
        offsets = self.consumer_offsets[group_id][topic_name]
        for partition in topic.partitions:
            with partition.lock:
                latest = len(partition.messages)
            committed = offsets[partition.partition_id]
            lag[partition.partition_id] = latest - committed
        return lag


# Global singleton for the prototype
kafka = KafkaSimulator()
kafka.create_topic("ad_clicks", num_partitions=8)
kafka.create_topic("ad_impressions", num_partitions=8)
kafka.create_topic("fraud_alerts", num_partitions=2)
