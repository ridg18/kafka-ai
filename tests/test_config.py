"""Tests for Kafka AI."""
import pytest
from kafka_ai.config import ConfigManager, KafkaClusterConfig


def test_config_manager_initialization():
    """Test that ConfigManager initializes correctly."""
    config_manager = ConfigManager()
    assert config_manager is not None
    assert isinstance(config_manager.list_clusters(), list)


def test_kafka_cluster_config():
    """Test KafkaClusterConfig dataclass."""
    config = KafkaClusterConfig(
        name="test",
        bootstrap_servers="localhost:9092"
    )
    assert config.name == "test"
    assert config.bootstrap_servers == "localhost:9092"
    assert config.security_protocol == "PLAINTEXT"


def test_add_and_get_cluster():
    """Test adding and retrieving cluster configuration."""
    import tempfile
    import os
    
    # Use temporary config file
    with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.yaml') as f:
        temp_config = f.name
    
    try:
        config_manager = ConfigManager(config_path=temp_config)
        
        # Add a cluster
        cluster_config = KafkaClusterConfig(
            name="test-cluster",
            bootstrap_servers="localhost:9092"
        )
        config_manager.add_cluster(cluster_config)
        
        # Retrieve the cluster
        retrieved = config_manager.get_cluster("test-cluster")
        assert retrieved is not None
        assert retrieved.name == "test-cluster"
        assert retrieved.bootstrap_servers == "localhost:9092"
        
        # Check it's set as default
        assert config_manager._config["default_cluster"] == "test-cluster"
    finally:
        os.unlink(temp_config)


def test_list_clusters():
    """Test listing clusters."""
    import tempfile
    import os
    
    with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.yaml') as f:
        temp_config = f.name
    
    try:
        config_manager = ConfigManager(config_path=temp_config)
        
        # Add multiple clusters
        config_manager.add_cluster(KafkaClusterConfig(
            name="cluster1",
            bootstrap_servers="localhost:9092"
        ))
        config_manager.add_cluster(KafkaClusterConfig(
            name="cluster2",
            bootstrap_servers="localhost:9093"
        ))
        
        clusters = config_manager.list_clusters()
        assert len(clusters) == 2
        assert "cluster1" in clusters
        assert "cluster2" in clusters
    finally:
        os.unlink(temp_config)
