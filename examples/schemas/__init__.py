"""Universal Intelligence Schemas (USPTO & SAM.gov)."""
from .patent import (
    PatentRecord,
    ArtifactLinks,
    ExpirationCondition,
    SystemOutputRecord,
    WebSocketEventFrame,
)
from .sam import (
    ContractRecord,
    ContractArtifacts,
    ProcurementType,
    SetAsideType,
    SamOutputRecord,
    SamWebSocketFrame,
)

__all__ = [
    "PatentRecord",
    "ArtifactLinks",
    "ExpirationCondition",
    "SystemOutputRecord",
    "WebSocketEventFrame",
    "ContractRecord",
    "ContractArtifacts",
    "ProcurementType",
    "SetAsideType",
    "SamOutputRecord",
    "SamWebSocketFrame",
]
