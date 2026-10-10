"""USPTO Patent Intelligence Schemas."""
from .patent import (
    PatentRecord,
    ArtifactLinks,
    ExpirationCondition,
    SystemOutputRecord,
    WebSocketEventFrame,
)

__all__ = [
    "PatentRecord",
    "ArtifactLinks",
    "ExpirationCondition",
    "SystemOutputRecord",
    "WebSocketEventFrame",
]
