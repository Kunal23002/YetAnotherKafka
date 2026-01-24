"""Configuration management for YetAnotherKafka"""
import yaml
import os
from pathlib import Path
from typing import Any, Dict


class Config:
    """Configuration singleton"""
    
    _instance = None
    _config = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def load(self, config_path: str = None):
        """Load configuration from YAML file"""
        if config_path is None:
            # Try to find config.yaml in project root
            current_dir = Path(__file__).parent.parent.parent
            config_path = current_dir / "config.yaml"
        
        with open(config_path, 'r') as f:
            self._config = yaml.safe_load(f)
        
        # Override with environment variables
        self._apply_env_overrides()
    
    def _apply_env_overrides(self):
        """Apply environment variable overrides"""
        # Broker ID for distributed deployment
        broker_id = os.getenv('BROKER_ID')
        if broker_id:
            if 'broker' not in self._config:
                self._config['broker'] = {}
            self._config['broker']['id'] = int(broker_id)
        
        # Zookeeper host
        zk_host = os.getenv('ZOOKEEPER_HOST')
        if zk_host:
            self._config['zookeeper']['host'] = zk_host
        
        # Data directory
        data_dir = os.getenv('DATA_DIR')
        if data_dir:
            self._config['storage']['data_dir'] = data_dir
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value using dot notation (e.g., 'cluster.brokers.count')"""
        if self._config is None:
            self.load()
        
        keys = key.split('.')
        value = self._config
        
        for k in keys:
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default
        
        return value
    
    def get_all(self) -> Dict:
        """Get entire configuration"""
        if self._config is None:
            self.load()
        return self._config


# Singleton instance
config = Config()
