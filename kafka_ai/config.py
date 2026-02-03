"""Configuration management for Kafka AI CLI."""
import os
import yaml
from pathlib import Path
from typing import Dict, Optional, Literal
from dataclasses import dataclass
from enum import Enum


class AIProvider(str, Enum):
    """Supported AI providers."""
    ANTHROPIC = "anthropic"
    GEMINI = "gemini"


@dataclass
class KafkaClusterConfig:
    """Configuration for a Kafka cluster."""
    name: str
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    schema_registry_url: Optional[str] = None


class ConfigManager:
    """Manages configuration for Kafka clusters."""
    
    def __init__(self, config_path: Optional[str] = None):
        self.config_path = config_path or self._get_default_config_path()
        self.config_dir = Path(self.config_path).parent
        self.config_dir.mkdir(parents=True, exist_ok=True)
        self._config = self._load_config()
    
    @staticmethod
    def _get_default_config_path() -> str:
        """Get the default configuration file path."""
        home = Path.home()
        return str(home / ".kafka-ai" / "config.yaml")
    
    def _load_config(self) -> Dict:
        """Load configuration from file."""
        default_config = {
            "clusters": {}, 
            "default_cluster": None,
            "ai_provider": AIProvider.ANTHROPIC.value
        }
        
        if not Path(self.config_path).exists():
            return default_config
        
        with open(self.config_path, 'r') as f:
            config = yaml.safe_load(f) or default_config
            # Ensure ai_provider exists (for backwards compatibility)
            if "ai_provider" not in config:
                config["ai_provider"] = AIProvider.ANTHROPIC.value
            return config
    
    def save_config(self):
        """Save configuration to file."""
        with open(self.config_path, 'w') as f:
            yaml.dump(self._config, f, default_flow_style=False)
    
    def add_cluster(self, config: KafkaClusterConfig):
        """Add a new cluster configuration."""
        self._config["clusters"][config.name] = {
            "bootstrap_servers": config.bootstrap_servers,
            "security_protocol": config.security_protocol,
            "sasl_mechanism": config.sasl_mechanism,
            "sasl_username": config.sasl_username,
            "sasl_password": config.sasl_password,
            "schema_registry_url": config.schema_registry_url,
        }
        
        # Set as default if it's the first cluster
        if not self._config.get("default_cluster"):
            self._config["default_cluster"] = config.name
        
        self.save_config()
    
    def get_cluster(self, name: Optional[str] = None) -> Optional[KafkaClusterConfig]:
        """Get cluster configuration by name, or default cluster if name is None."""
        cluster_name = name or self._config.get("default_cluster")
        
        if not cluster_name:
            return None
        
        cluster_data = self._config["clusters"].get(cluster_name)
        if not cluster_data:
            return None
        
        return KafkaClusterConfig(
            name=cluster_name,
            **cluster_data
        )
    
    def list_clusters(self) -> list[str]:
        """List all configured cluster names."""
        return list(self._config["clusters"].keys())
    
    def set_default_cluster(self, name: str):
        """Set the default cluster."""
        if name not in self._config["clusters"]:
            raise ValueError(f"Cluster '{name}' not found")
        self._config["default_cluster"] = name
        self.save_config()
    
    def remove_cluster(self, name: str):
        """Remove a cluster configuration."""
        if name in self._config["clusters"]:
            del self._config["clusters"][name]
            if self._config.get("default_cluster") == name:
                # Set new default to first available cluster
                clusters = list(self._config["clusters"].keys())
                self._config["default_cluster"] = clusters[0] if clusters else None
            self.save_config()
    
    def get_ai_provider(self) -> AIProvider:
        """Get the configured AI provider."""
        provider_str = self._config.get("ai_provider", AIProvider.ANTHROPIC.value)
        try:
            return AIProvider(provider_str)
        except ValueError:
            return AIProvider.ANTHROPIC
    
    def set_ai_provider(self, provider: AIProvider):
        """Set the AI provider."""
        self._config["ai_provider"] = provider.value
        self.save_config()