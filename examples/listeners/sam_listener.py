#!/usr/bin/env python3
"""
SAM.gov Contract Opportunities Listener.
Polls the SAM.gov Opportunities API (or generates high-fidelity mock procurement events)
and emits events to the Rust Event Engine.
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
import urllib.request
import urllib.error

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from schemas.sam import ContractArtifacts, ContractRecord, ProcurementType, SetAsideType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [SAM-Listener] %(message)s",
)
logger = logging.getLogger("sam_listener")

SAM_API_BASE = "https://api.sam.gov/opportunities/v2/search"
DEFAULT_ENGINE_URL = os.getenv("ENGINE_URL", "http://localhost:8080")


class SamGovContractListener:
    def __init__(
        self,
        engine_url: str = DEFAULT_ENGINE_URL,
        api_key: Optional[str] = None,
        mock_only: bool = False,
    ):
        self.engine_url = engine_url.rstrip("/")
        self.api_key = api_key or os.getenv("SAM_GOV_API_KEY")
        self.mock_only = mock_only or not bool(self.api_key)
        self.seen_notice_ids = set()

        if self.mock_only:
            logger.info("SAM_GOV_API_KEY not supplied; active mode: HIGH-FIDELITY MOCK GENERATOR")
        else:
            logger.info("SAM_GOV_API_KEY supplied; active mode: SAM.GOV OPPORTUNITIES API")

    def fetch_opportunities(self) -> List[ContractRecord]:
        """Fetches records from SAM.gov API or mock generator and filters for criteria."""
        if self.mock_only:
            candidates = self.generate_mock_opportunities()
        else:
            candidates = self.query_sam_api()

        today = date.today()
        qualified: List[ContractRecord] = []

        for opp in candidates:
            if opp.notice_id in self.seen_notice_ids:
                continue

            # Filtering:
            # 1. Procurement types: 'o', 'p', 'k'
            # 2. Posted within window (NOW - 1 day to NOW)
            # 3. High-value NAICS or set-aside
            valid_type = opp.procurement_type in ("o", "p", "k")
            valid_date = opp.is_posted_within_window(today, max_days=2)
            valid_target = opp.is_target_naics() or (opp.set_aside and opp.set_aside != "None")

            if valid_type and valid_date and valid_target:
                qualified.append(opp)
                self.seen_notice_ids.add(opp.notice_id)
            else:
                logger.debug(
                    "Skipping opportunity %s (type=%s, naics=%s, posted=%s)",
                    opp.solicitation_number,
                    opp.procurement_type,
                    opp.naics_code,
                    opp.posted_date,
                )

        return qualified

    def query_sam_api(self) -> List[ContractRecord]:
        """Queries the SAM.gov Public Get Opportunities API."""
        today = date.today()
        posted_from = (today - timedelta(days=1)).strftime("%m/%d/%Y")
        posted_to = today.strftime("%m/%d/%Y")

        params = (
            f"?api_key={self.api_key}"
            f"&postedFrom={posted_from}"
            f"&postedTo={posted_to}"
            f"&ptype=o,p,k"
            f"&limit=25"
        )
        url = f"{SAM_API_BASE}{params}"
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "ProcurementIntelligenceEngine/1.0",
                "Accept": "application/json",
            },
        )

        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                records: List[ContractRecord] = []
                for item in data.get("opportunitiesData", []):
                    rec = self._parse_sam_item(item)
                    if rec:
                        records.append(rec)
                return records
        except Exception as e:
            logger.warning("SAM.gov API query failed (%s); falling back to mock generator", e)
            return self.generate_mock_opportunities()

    def _parse_sam_item(self, item: Dict[str, Any]) -> Optional[ContractRecord]:
        try:
            notice_id = item.get("noticeId", "")
            sol_num = item.get("solicitationNumber") or item.get("noticeId") or f"SOL-{notice_id[:8]}"
            title = item.get("title", "Untitled Solicitation")
            agency = item.get("department", "Federal Government")
            sub_tier = item.get("subTier")
            office = item.get("office")
            posted_date_str = item.get("postedDate", "")[:10]
            posted_d = datetime.strptime(posted_date_str, "%Y-%m-%d").date()

            deadline_str = item.get("responseDeadLine")
            deadline = None
            if deadline_str:
                try:
                    deadline = datetime.fromisoformat(deadline_str.replace("Z", "+00:00"))
                except Exception:
                    pass

            p_type = item.get("type", "o")
            naics = item.get("naicsCode", "541512")
            set_aside = item.get("typeOfSetAsideDescription")

            desc = item.get("description", "No Statement of Work provided.")
            ui_link = item.get("uiLink") or f"https://sam.gov/opp/{notice_id}/view"

            poc = item.get("pointOfContact", [{}])
            poc_first = poc[0] if poc else {}

            artifacts = ContractArtifacts(
                sam_gov_url=ui_link,
                attachments=[],
                poc_email=poc_first.get("email"),
                poc_name=poc_first.get("fullName"),
                poc_phone=poc_first.get("phone"),
                naics_code=naics,
                set_aside=set_aside,
            )

            return ContractRecord(
                notice_id=notice_id,
                solicitation_number=sol_num,
                title=title,
                agency=agency,
                sub_tier=sub_tier,
                office=office,
                posted_date=posted_d,
                response_deadline=deadline,
                procurement_type=p_type,
                naics_code=naics,
                set_aside=set_aside,
                description=desc,
                artifacts=artifacts,
            )
        except Exception as err:
            logger.debug("Failed to parse SAM raw item: %s", err)
            return None

    def generate_mock_opportunities(self) -> List[ContractRecord]:
        """Generates realistic high-value federal contract opportunities."""
        today = date.today()

        mock_templates = [
            {
                "notice_id": "sam-opp-w9124d-001",
                "solicitation_number": "W9124D24R0001",
                "title": "W9124D24R0001 - Enterprise Multi-Cloud Migration & Zero-Trust Network Architecture",
                "agency": "Department of the Army",
                "sub_tier": "Defense Information Systems Agency (DISA)",
                "office": "MICC - Fort Eustis Contracting Activity",
                "days_offset": 0,
                "procurement_type": "o",  # Solicitation
                "naics_code": "541512",  # Computer Systems Design
                "set_aside": "Total Small Business Set-Aside (FAR 19.5)",
                "budget": "$48,500,000 (5-Year IDIQ)",
                "poc_name": "Major Sarah Jenkins",
                "poc_email": "sarah.jenkins.civ@mail.mil",
                "poc_phone": "757-555-0142",
                "description": (
                    "The Department of the Army and DISA require commercial contractor support to modernize legacy on-premise "
                    "tactical data centers into an IL5/IL6 FedRAMP High multi-cloud containerized environment (AWS GovCloud / Azure Government). "
                    "Scope includes implementing NIST SP 800-207 Zero-Trust Architecture, micro-segmentation, ICAM identity integration, "
                    "and automated CI/CD deployment pipelines using Kubernetes and Terraform. "
                    "Offerors must possess Top Secret Facility Clearance (FCL) and AWS/Azure Certified Solutions Architect Professional personnel."
                ),
                "attachments": [
                    {"title": "Attachment 1 - Statement of Work (SOW).pdf", "url": "https://sam.gov/files/sow.pdf"},
                    {"title": "Attachment 2 - Section L & M Evaluation Criteria.docx", "url": "https://sam.gov/files/criteria.docx"},
                ],
            },
            {
                "notice_id": "sam-opp-70fa60-042",
                "solicitation_number": "70FA6024R00000042",
                "title": "70FA6024R00000042 - National Cyber Threat Intelligence & Autonomous SIEM Pipeline",
                "agency": "Department of Homeland Security",
                "sub_tier": "Cybersecurity and Infrastructure Security Agency (CISA)",
                "office": "Office of the Chief Procurement Officer",
                "days_offset": 1,
                "procurement_type": "o",  # Solicitation
                "naics_code": "541519",  # Other Computer Related Services
                "set_aside": "8(a) Competitive Sole Source / Set-Aside",
                "budget": "$22,500,000",
                "poc_name": "Marcus Vance",
                "poc_email": "marcus.vance@cisa.dhs.gov",
                "poc_phone": "202-555-8910",
                "description": (
                    "CISA requires an advanced automated Cyber Threat Intelligence (CTI) enrichment and incident response platform. "
                    "The solution must ingest STIX/TAXII threat feeds, perform machine learning correlation on over 500 million daily telemetry events, "
                    "and provide automated playbook orchestration with Splunk and Cortex XSOAR. "
                    "Key requirements: SOC 2 Type II compliance, FedRAMP Moderate baseline authorization, and 24/7 dedicated engineering support."
                ),
                "attachments": [
                    {"title": "Solicitation 70FA6024R00000042.pdf", "url": "https://sam.gov/files/solicitation.pdf"},
                    {"title": "Pricing Schedule Sheet B.xlsx", "url": "https://sam.gov/files/pricing.xlsx"},
                ],
            },
            {
                "notice_id": "sam-opp-n00024-6310",
                "solicitation_number": "N00024-24-R-6310",
                "title": "N00024-24-R-6310 - Unmanned Undersea Vehicle (UUV) Edge Sensor Fusion & Autonomy",
                "agency": "Department of the Navy",
                "sub_tier": "Naval Sea Systems Command (NAVSEA)",
                "office": "Naval Undersea Warfare Center (NUWC)",
                "days_offset": 0,
                "procurement_type": "k",  # Combined Synopsis/Solicitation
                "naics_code": "541330",  # Engineering Services
                "set_aside": "Service-Disabled Veteran-Owned Small Business (SDVOSB)",
                "budget": "$15,000,000",
                "poc_name": "Commander David Chen",
                "poc_email": "david.chen.mil@navy.mil",
                "poc_phone": "401-555-3211",
                "description": (
                    "NAVSEA Division Newport is procuring low-power ruggedized edge computing payloads for autonomous unmanned undersea vehicles. "
                    "The payload must fuse side-scan sonar, acoustic Doppler velocity logs (DVL), and inertial navigation sensors to perform "
                    "autonomous obstacle avoidance and mine countermeasure mapping in GPS-denied littoral waters. "
                    "Mil-STD-810H environmental testing and ITAR compliance strictly required."
                ),
                "attachments": [
                    {"title": "Performance Work Statement - UUV Autonomy.pdf", "url": "https://sam.gov/files/pws.pdf"}
                ],
            },
            {
                "notice_id": "sam-opp-fa8726-0012",
                "solicitation_number": "FA8726-24-R-0012",
                "title": "FA8726-24-R-0012 - Tactical Software-Defined Radio (SDR) Mesh Communications Network",
                "agency": "Department of the Air Force",
                "sub_tier": "Air Force Life Cycle Management Center (AFLCMC)",
                "office": "Hanscom AFB Command and Control",
                "days_offset": 1,
                "procurement_type": "p",  # Pre-solicitation
                "naics_code": "541330",  # Engineering Services
                "set_aside": "None (Full and Open Competition)",
                "budget": "$85,000,000",
                "poc_name": "Captain Ryan O'Connor",
                "poc_email": "ryan.oconnor@us.af.mil",
                "poc_phone": "781-555-7762",
                "description": (
                    "Pre-solicitation notice for the rapid prototyping of airborne ad-hoc tactical software-defined radio communications nodes. "
                    "System must provide anti-jamming L-Band and C-Band mesh networking across manned and unmanned aerial platforms with low probability of intercept (LPI). "
                    "Full RFP expected to release in Q4."
                ),
                "attachments": [
                    {"title": "Draft Technical Requirements Document (TRD).pdf", "url": "https://sam.gov/files/trd.pdf"}
                ],
            },
            {
                "notice_id": "sam-opp-140d04-0018",
                "solicitation_number": "140D0424R0018",
                "title": "140D0424R0018 - Geospatial Satellite Imagery Analysis & AI Land Cover Classification",
                "agency": "Department of the Interior",
                "sub_tier": "US Geological Survey (USGS)",
                "office": "Office of Acquisitions and Grants",
                "days_offset": 0,
                "procurement_type": "o",  # Solicitation
                "naics_code": "541511",  # Custom Computer Programming
                "set_aside": "Total Small Business Set-Aside",
                "budget": "$9,200,000",
                "poc_name": "Elena Rostova",
                "poc_email": "erostova@usgs.gov",
                "poc_phone": "703-555-4320",
                "description": (
                    "USGS Earth Resources Observation and Science (EROS) Center requires contractor support to build computer vision models "
                    "analyzing multi-spectral Landsat and Sentinel-2 satellite imagery for automated wildfire burn severity and agricultural water usage monitoring. "
                    "Deliverables include Python GDAL/Rasterio pipeline, cloud-native STAC cataloging, and public REST APIs."
                ),
                "attachments": [
                    {"title": "USGS Solicitation 140D0424R0018.pdf", "url": "https://sam.gov/files/usgs.pdf"}
                ],
            },
        ]

        opportunities: List[ContractRecord] = []
        for t in mock_templates:
            p_date = today - timedelta(days=t["days_offset"])
            deadline = datetime.now(timezone.utc) + timedelta(days=30 - t["days_offset"] * 5)

            n_id = t["notice_id"]
            artifacts = ContractArtifacts(
                sam_gov_url=f"https://sam.gov/opp/{n_id}/view",
                attachments=t.get("attachments", []),
                poc_email=t.get("poc_email"),
                poc_name=t.get("poc_name"),
                poc_phone=t.get("poc_phone"),
                naics_code=t["naics_code"],
                set_aside=t["set_aside"],
            )

            record = ContractRecord(
                notice_id=n_id,
                solicitation_number=t["solicitation_number"],
                title=t["title"],
                agency=t["agency"],
                sub_tier=t.get("sub_tier"),
                office=t.get("office"),
                posted_date=p_date,
                response_deadline=deadline,
                procurement_type=t["procurement_type"],
                naics_code=t["naics_code"],
                set_aside=t["set_aside"],
                description=t["description"],
                estimated_budget=t.get("budget"),
                place_of_performance="Washington, DC / Remote",
                artifacts=artifacts,
            )
            opportunities.append(record)

        return opportunities

    def emit_event(self, opp: ContractRecord) -> bool:
        """Emits a structured contract event to the Rust Event Engine."""
        event_type = (
            "contract.presolicitation"
            if opp.procurement_type == "p"
            else "contract.solicitation"
        )

        payload_summary = (
            f"SAM.gov Federal Procurement Opportunity: {opp.solicitation_number} - {opp.title}. "
            f"Agency: {opp.agency} ({opp.sub_tier or ''}). "
            f"Type: {opp.procurement_type}. NAICS: {opp.naics_code}. "
            f"Set-Aside: {opp.set_aside or 'None'}. Budget: {opp.estimated_budget or 'N/A'}. "
            f"Description: {opp.description}"
        )

        event_payload = {
            "payload": payload_summary,
            "metadata": {
                "workflow_id": "sam_gov_contracts",
                "event_type": event_type,
                "solicitation_number": opp.solicitation_number,
                "title": opp.title,
                "agency": opp.agency,
                "naics_code": opp.naics_code,
                "contract_record": opp.model_dump(mode="json"),
            },
        }

        url = f"{self.engine_url}/events"
        data_bytes = json.dumps(event_payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data_bytes,
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                if resp.status in (200, 201, 202):
                    res_json = json.loads(resp.read().decode("utf-8"))
                    logger.info(
                        "Emitted event for %s -> Enqueued task %s (%s)",
                        opp.solicitation_number,
                        res_json.get("id"),
                        event_type,
                    )
                    return True
                else:
                    logger.error("Engine returned status %s", resp.status)
                    return False
        except urllib.error.URLError as e:
            logger.error("Failed to connect to Event Engine at %s: %s", url, e)
            return False

    def run_once(self) -> int:
        """Runs a single polling / emission cycle."""
        opps = self.fetch_opportunities()
        count = 0
        for opp in opps:
            if self.emit_event(opp):
                count += 1
        return count

    def run_loop(self, interval_seconds: int = 60):
        """Continuously polls and emits events on an interval."""
        logger.info("Starting SAM.gov contract listener loop (interval: %ds)", interval_seconds)
        while True:
            try:
                count = self.run_once()
                if count > 0:
                    logger.info("Cycle completed: %d contract opportunities emitted", count)
            except Exception as e:
                logger.error("Error in SAM listener loop: %s", e)
            time.sleep(interval_seconds)


def main():
    parser = argparse.ArgumentParser(description="SAM.gov Contract Opportunities Listener")
    parser.add_argument("--engine-url", default=DEFAULT_ENGINE_URL, help="Event Engine base URL")
    parser.add_argument("--api-key", default=None, help="SAM.gov API Key")
    parser.add_argument("--mock-only", action="store_true", help="Force mock generator mode")
    parser.add_argument("--once", action="store_true", help="Run once and exit")
    parser.add_argument("--interval", type=int, default=60, help="Poll interval in seconds")

    args = parser.parse_args()

    listener = SamGovContractListener(
        engine_url=args.engine_url,
        api_key=args.api_key,
        mock_only=args.mock_only,
    )

    if args.once:
        emitted = listener.run_once()
        print(f"Emitted {emitted} contract events")
    else:
        listener.run_loop(args.interval)


if __name__ == "__main__":
    main()
