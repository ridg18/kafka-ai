"""Kafka client wrapper for operations."""
import json
from typing import List, Dict, Optional, Any
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource, ResourceType
from dataclasses import dataclass


@dataclass
class TopicInfo:
    """Information about a Kafka topic."""
    name: str
    partitions: int
    replication_factor: int
    configs: Dict[str, str]


@dataclass
class ConsumerGroupInfo:
    """Information about a consumer group."""
    group_id: str
    state: str
    members: int


@dataclass
class Message:
    """A Kafka message."""
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    value: str
    timestamp: int


class KafkaClientWrapper:
    """Wrapper for Kafka operations using confluent-kafka."""
    
    def __init__(self, bootstrap_servers: str, **kwargs):
        """Initialize Kafka client with connection details."""
        self.bootstrap_servers = bootstrap_servers
        self.config = {
            'bootstrap.servers': bootstrap_servers,
            **kwargs
        }
        self.admin_client = AdminClient(self.config)
    
    def list_topics(self, pattern: Optional[str] = None) -> List[str]:
        """List all topics, optionally filtered by pattern."""
        metadata = self.admin_client.list_topics(timeout=10)
        topics = list(metadata.topics.keys())
        
        if pattern:
            import re
            regex = re.compile(pattern)
            topics = [t for t in topics if regex.search(t)]
        
        return sorted(topics)
    
    def describe_topic(self, topic_name: str) -> Optional[TopicInfo]:
        """Get detailed information about a topic."""
        metadata = self.admin_client.list_topics(topic=topic_name, timeout=10)
        
        if topic_name not in metadata.topics:
            return None
        
        topic_metadata = metadata.topics[topic_name]
        
        # Get topic configurations
        resource = ConfigResource(ResourceType.TOPIC, topic_name)
        configs_future = self.admin_client.describe_configs([resource])
        configs = {}
        
        for res, future in configs_future.items():
            try:
                config_dict = future.result()
                configs = {k: v.value for k, v in config_dict.items()}
            except Exception:
                pass
        
        return TopicInfo(
            name=topic_name,
            partitions=len(topic_metadata.partitions),
            replication_factor=len(topic_metadata.partitions[0].replicas) if topic_metadata.partitions else 0,
            configs=configs
        )
    
    def create_topic(self, topic_name: str, num_partitions: int = 1, 
                     replication_factor: int = 1, configs: Optional[Dict[str, str]] = None) -> bool:
        """Create a new topic."""
        new_topic = NewTopic(
            topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            config=configs or {}
        )
        
        futures = self.admin_client.create_topics([new_topic])
        
        for topic, future in futures.items():
            try:
                future.result()
                return True
            except Exception as e:
                raise Exception(f"Failed to create topic: {e}")
    
    def delete_topic(self, topic_name: str) -> bool:
        """Delete a topic."""
        futures = self.admin_client.delete_topics([topic_name])
        
        for topic, future in futures.items():
            try:
                future.result()
                return True
            except Exception as e:
                raise Exception(f"Failed to delete topic: {e}")
    
    def add_partitions(self, topic_name: str, total_partitions: int) -> bool:
        """Increase the number of partitions for a topic."""
        from confluent_kafka.admin import NewPartitions
        
        new_partitions = {topic_name: NewPartitions(total_partitions)}
        futures = self.admin_client.create_partitions(new_partitions)
        
        for topic, future in futures.items():
            try:
                future.result()
                return True
            except Exception as e:
                raise Exception(f"Failed to add partitions: {e}")
    
    def produce_message(self, topic: str, value: str, key: Optional[str] = None) -> bool:
        """Send a message to a topic."""
        producer_config = self.config.copy()
        producer = Producer(producer_config)
        
        try:
            producer.produce(
                topic,
                key=key.encode('utf-8') if key else None,
                value=value.encode('utf-8'),
                callback=lambda err, msg: None
            )
            producer.flush(timeout=10)
            return True
        except Exception as e:
            raise Exception(f"Failed to produce message: {e}")
    
    def consume_messages(self, topic: str, num_messages: int = 10, 
                        from_beginning: bool = False, 
                        group_id: Optional[str] = None) -> List[Message]:
        """Consume messages from a topic."""
        consumer_config = self.config.copy()
        consumer_config.update({
            'group.id': group_id or f'kafka-ai-{topic}',
            'auto.offset.reset': 'earliest' if from_beginning else 'latest',
            'enable.auto.commit': False
        })
        
        consumer = Consumer(consumer_config)
        consumer.subscribe([topic])
        
        messages = []
        try:
            for _ in range(num_messages * 10):  # Try more times to get messages
                msg = consumer.poll(timeout=2.0)
                
                if msg is None:
                    if messages:  # If we got some messages, that's enough
                        break
                    continue
                
                if msg.error():
                    continue
                
                messages.append(Message(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=msg.key().decode('utf-8') if msg.key() else None,
                    value=msg.value().decode('utf-8') if msg.value() else '',
                    timestamp=msg.timestamp()[1] if msg.timestamp()[0] > 0 else 0
                ))
                
                if len(messages) >= num_messages:
                    break
        finally:
            consumer.close()
        
        return messages
    
    def list_consumer_groups(self) -> List[str]:
        """List all consumer groups."""
        groups = self.admin_client.list_groups(timeout=10)
        return [group.id for group in groups.valid]
    
    def describe_consumer_group(self, group_id: str) -> Optional[ConsumerGroupInfo]:
        """Get information about a consumer group."""
        groups = self.admin_client.list_groups(timeout=10)
        
        for group in groups.valid:
            if group.id == group_id:
                return ConsumerGroupInfo(
                    group_id=group.id,
                    state=group.state or "Unknown",
                    members=len(group.members)
                )
        
        return None
    
    def get_consumer_group_lag(self, group_id: str) -> Dict[str, Any]:
        """Get lag information for a consumer group."""
        # This is a simplified version - full implementation would need to compare
        # committed offsets with high water marks
        from confluent_kafka.admin import ConsumerGroupTopicPartitions
        
        try:
            # Get committed offsets
            result = self.admin_client.list_consumer_group_offsets([group_id])
            
            lag_info = {}
            for group, future in result.items():
                try:
                    offsets = future.result()
                    for topic_partition in offsets.topic_partitions:
                        key = f"{topic_partition.topic}-{topic_partition.partition}"
                        lag_info[key] = {
                            "topic": topic_partition.topic,
                            "partition": topic_partition.partition,
                            "offset": topic_partition.offset,
                        }
                except Exception as e:
                    pass
            
            return lag_info
        except Exception as e:
            raise Exception(f"Failed to get consumer group lag: {e}")
