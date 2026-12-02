"""
BlobForge Configuration

Local env vars:
- BLOBFORGE_COORDINATOR_URL, BLOBFORGE_COORDINATOR_TOKEN
- BLOBFORGE_WORKER_ID, BLOBFORGE_LOG_LEVEL

Runtime config (fetched from the coordinator, with local defaults):
- max_retries, heartbeat_interval, stale_timeout_minutes, conversion_timeout
"""
import os
import hashlib
import socket
import logging
import time
import platform
from typing import Dict, Any

from .utils import utc_now_iso

# =============================================================================
# Logging Configuration (Local - needed before anything else)
# =============================================================================
LOG_LEVEL = os.getenv("BLOBFORGE_LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# =============================================================================
# Coordinator connection
# =============================================================================
COORDINATOR_URL = os.getenv("BLOBFORGE_COORDINATOR_URL", "").rstrip("/")
COORDINATOR_TOKEN = os.getenv("BLOBFORGE_COORDINATOR_TOKEN", "")


# =============================================================================
# Static Configuration (not configurable remotely)
# =============================================================================
PRIORITIES = ["1_critical", "2_high", "3_normal", "4_low", "5_background"]
DEFAULT_PRIORITY = "3_normal"

# =============================================================================
# Worker Identity (Local - machine-specific)
# =============================================================================
def _generate_worker_id() -> str:
    """Generate a stable worker ID based on machine characteristics."""
    try:
        hostname = socket.gethostname()
        machine_id = ""
        try:
            with open("/etc/machine-id", "r") as f:
                machine_id = f.read().strip()
        except FileNotFoundError:
            pass
        
        fingerprint = f"{hostname}:{machine_id}"
        return hashlib.sha256(fingerprint.encode()).hexdigest()[:12]
    except Exception:
        import uuid
        return str(uuid.uuid4())[:12]

WORKER_ID = os.getenv("BLOBFORGE_WORKER_ID", None) or _generate_worker_id()

def get_worker_metadata() -> Dict[str, Any]:
    """Get metadata about the current worker machine."""
    hostname = socket.gethostname()
    
    # Try to get more system info
    try:
        import psutil
        cpu_count = psutil.cpu_count()
        memory_gb = round(psutil.virtual_memory().total / (1024**3), 1)
    except ImportError:
        cpu_count = os.cpu_count()
        memory_gb = None
    
    return {
        "worker_id": WORKER_ID,
        "hostname": hostname,
        "platform": platform.system(),
        "platform_release": platform.release(),
        "python_version": platform.python_version(),
        "cpu_count": cpu_count,
        "memory_gb": memory_gb,
        "registered_at": utc_now_iso(),
        "pid": os.getpid(),
    }

# =============================================================================
# Remote Configuration (fetched from S3 with TTL cache)
# =============================================================================
class RemoteConfig:
    """
    Fetches and caches configuration from the Bunny coordinator.
    
    Defaults are used until first successful fetch.
    Config is refreshed when TTL expires (checked on get()).
    """
    
    # Default values (used until remote config is fetched)
    DEFAULTS = {
        "max_retries": 3,
        "heartbeat_interval": 60,
        "stale_timeout_minutes": 15,
        "conversion_timeout": 3600,
    }
    
    TTL_SECONDS = 3600  # 1 hour cache
    
    def __init__(self):
        self._config: Dict[str, Any] = self.DEFAULTS.copy()
        self._last_fetch: float = 0

    def _fetch_remote(self) -> bool:
        """Fetch config from the coordinator, retaining defaults on failure."""
        coordinator_url = os.getenv("BLOBFORGE_COORDINATOR_URL", COORDINATOR_URL).rstrip("/")
        coordinator_token = os.getenv("BLOBFORGE_COORDINATOR_TOKEN", COORDINATOR_TOKEN)
        if coordinator_url and coordinator_token:
            try:
                from .coordinator_client import CoordinatorClient

                data = CoordinatorClient().get_config()
                for k, v in data.items():
                    if k in self.DEFAULTS:
                        self._config[k] = v
                self._last_fetch = time.time()
                logger.debug(f"Fetched coordinator config: {self._config}")
                return True
            except Exception as e:
                logger.warning(f"Could not fetch coordinator config: {e}")
                return False

        return False
    
    def _maybe_refresh(self):
        """Refresh config if TTL has expired."""
        if time.time() - self._last_fetch > self.TTL_SECONDS:
            self._fetch_remote()
    
    def get(self, key: str) -> Any:
        """Get a config value, refreshing from S3 if TTL expired."""
        self._maybe_refresh()
        return self._config.get(key, self.DEFAULTS.get(key))
    
    def get_all(self) -> Dict[str, Any]:
        """Get all config values."""
        self._maybe_refresh()
        return self._config.copy()
    
    def force_refresh(self):
        """Force a refresh from S3."""
        self._last_fetch = 0
        self._fetch_remote()
    
# Global instance
_remote_config = RemoteConfig()


# =============================================================================
# Config Accessors (for backward compatibility)
# =============================================================================
def get_max_retries() -> int:
    return _remote_config.get("max_retries")

def get_heartbeat_interval() -> int:
    return _remote_config.get("heartbeat_interval")

def get_stale_timeout_minutes() -> int:
    return _remote_config.get("stale_timeout_minutes")

def get_conversion_timeout() -> int:
    return _remote_config.get("conversion_timeout")

def get_remote_config() -> Dict[str, Any]:
    return _remote_config.get_all()

def refresh_remote_config():
    _remote_config.force_refresh() 
