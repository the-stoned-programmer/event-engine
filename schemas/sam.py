from datetime import date, datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field


class ProcurementType(str, Enum):
    SOLICITATION = "o"
    PRE_SOLICITATION = "p"
    COMBINED_SYNOPSIS = "k"


class SetAsideType(str, Enum):
    TOTAL_SMALL_BUSINESS = "SBA"
    SERVICE_DISABLED_VET = "SDVOSBC"
    WOMEN_OWNED = "WOSB"
    EIGHT_A = "8A"
    HUBZONE = "HUBZ"
    NONE_OPEN = "None"


class ContractArtifacts(BaseModel):
    sam_gov_url: str
    attachments: List[Dict[str, str]] = Field(default_factory=list)
    poc_email: Optional[str] = None
    poc_name: Optional[str] = None
    poc_phone: Optional[str] = None
    naics_code: Optional[str] = None
    set_aside: Optional[str] = None


class ContractRecord(BaseModel):
    notice_id: str
    solicitation_number: str
    title: str
    agency: str
    sub_tier: Optional[str] = None
    office: Optional[str] = None
    posted_date: date
    response_deadline: Optional[datetime] = None
    procurement_type: str  # 'o', 'p', or 'k'
    naics_code: str
    set_aside: Optional[str] = None
    description: str
    estimated_budget: Optional[str] = None
    place_of_performance: Optional[str] = None
    artifacts: ContractArtifacts

    def is_target_naics(self) -> bool:
        """Target engineering and technology NAICS codes."""
        target_prefixes = ["541511", "541512", "541513", "541519", "541330", "518210", "541715", "541611"]
        return any(self.naics_code.startswith(prefix) for prefix in target_prefixes)

    def is_posted_within_window(self, reference_date: Optional[date] = None, max_days: int = 2) -> bool:
        """Checks if opportunity was posted within window (default: NOW - 1 day to NOW)."""
        ref = reference_date or date.today()
        delta = (ref - self.posted_date).days
        return 0 <= delta <= max_days


class SamOutputRecord(BaseModel):
    id: str
    workflow_id: str = "sam_gov_contracts"
    event_type: str  # 'contract.solicitation' or 'contract.presolicitation'
    title: str
    summary: Optional[str] = None
    status: str = "completed"
    assigned_tier: str = "tier_1"  # 'tier_1', 'tier_2', 'tier_3'
    payload: Dict[str, Any]
    artifacts: Dict[str, Any]
    rich_content_markdown: Optional[str] = None
    created_at: Optional[str] = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )


class SamWebSocketFrame(BaseModel):
    workflow_id: str = "sam_gov_contracts"
    action: str = "WORKER_COMPLETED"
    id: str
    title: str
    assigned_tier: str
