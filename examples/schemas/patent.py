from datetime import date, datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class ExpirationCondition(str, Enum):
    CONDITION_A_LAPSED_EARLY = "condition_a_lapsed_early"
    CONDITION_B_STATUTORY_20YR = "condition_b_statutory_20yr"


class ArtifactLinks(BaseModel):
    google_patents: str
    uspto_url: str
    ipc_codes: List[str] = Field(default_factory=list)


class PatentRecord(BaseModel):
    patent_number: str
    title: str
    abstract: str
    grant_date: date
    expiration_date: date
    status: str
    fee_window: Optional[str] = None
    condition: ExpirationCondition
    ipc_codes: List[str] = Field(default_factory=list)
    assignee: Optional[str] = None
    independent_claims: List[str] = Field(default_factory=list)
    artifacts: ArtifactLinks

    def is_condition_a_valid(self, reference_date: Optional[date] = None) -> bool:
        """Condition A: Lapsed early between NOW - 180 days and NOW - 30 days."""
        ref = reference_date or date.today()
        delta = (ref - self.expiration_date).days
        is_fee_status = any(
            k in self.status.lower() for k in ["fee related", "lapsed", "expired - fee"]
        )
        return is_fee_status and 30 <= delta <= 180

    def is_condition_b_valid(self, reference_date: Optional[date] = None) -> bool:
        """Condition B: Reaching statutory 20-year term expiration within NOW + 60 days."""
        ref = reference_date or date.today()
        delta = (self.expiration_date - ref).days
        return 0 <= delta <= 60


class SystemOutputRecord(BaseModel):
    id: str
    workflow_id: str = "uspto_patents"
    event_type: str  # 'patent.expired' or 'patent.expiring_soon'
    title: str
    summary: Optional[str] = None
    status: str = "completed"  # 'queued', 'processing', 'completed', 'failed'
    assigned_tier: str = "tier_1"  # 'tier_1', 'tier_2', 'tier_3'
    payload: Dict[str, Any]
    artifacts: Dict[str, Any]
    rich_content_markdown: Optional[str] = None
    created_at: Optional[str] = Field(
        default_factory=lambda: datetime.utcnow().isoformat() + "Z"
    )


class WebSocketEventFrame(BaseModel):
    workflow_id: str = "uspto_patents"
    action: str = "WORKER_COMPLETED"
    id: str
    title: str
    assigned_tier: str
