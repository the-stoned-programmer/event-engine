#!/usr/bin/env python3
"""
USPTO Patent Intelligence Listener.
Polls USPTO Open Data Portal API (or generates realistic high-value mock patents)
and emits events to the Rust Event Engine.
"""

import argparse
import json
import logging
import os
import random
import sys
import time
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional
import urllib.request
import urllib.error

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from schemas.patent import ArtifactLinks, ExpirationCondition, PatentRecord

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [USPTO-Listener] %(message)s",
)
logger = logging.getLogger("uspto_listener")

USPTO_API_BASE = "https://api.uspto.gov/api/v1/patent/applications/search"
DEFAULT_ENGINE_URL = os.getenv("ENGINE_URL", "http://localhost:8080")


class UsptoPatentListener:
    def __init__(
        self,
        engine_url: str = DEFAULT_ENGINE_URL,
        api_key: Optional[str] = None,
        mock_only: bool = False,
    ):
        self.engine_url = engine_url.rstrip("/")
        self.api_key = api_key or os.getenv("USPTO_API_KEY")
        self.mock_only = mock_only or not bool(self.api_key)
        self.seen_patent_numbers = set()

        if self.mock_only:
            logger.info("USPTO_API_KEY not supplied; active mode: HIGH-FIDELITY MOCK GENERATOR")
        else:
            logger.info("USPTO_API_KEY supplied; active mode: USPTO OPEN DATA API")

    def fetch_patents(self) -> List[PatentRecord]:
        """Fetches records from USPTO API or mock generator and filters for Conditions A and B."""
        if self.mock_only:
            candidates = self.generate_mock_patents()
        else:
            candidates = self.query_uspto_api()

        today = date.today()
        qualified: List[PatentRecord] = []

        for p in candidates:
            if p.patent_number in self.seen_patent_numbers:
                continue

            # Strict Filtering: Condition A or Condition B
            cond_a = p.is_condition_a_valid(today)
            cond_b = p.is_condition_b_valid(today)

            if cond_a or cond_b:
                qualified.append(p)
                self.seen_patent_numbers.add(p.patent_number)
            else:
                logger.debug(
                    "Skipping patent %s (does not meet 30-180d lapse or <60d term expiry)",
                    p.patent_number,
                )

        return qualified

    def query_uspto_api(self) -> List[PatentRecord]:
        """Queries the USPTO Open Data Portal search endpoint."""
        headers = {
            "User-Agent": "PatentIntelligenceEngine/1.0",
            "Accept": "application/json",
            "X-API-KEY": self.api_key or "",
        }

        # Search for fee-expired or near-expiry utility patents
        url = f"{USPTO_API_BASE}?status=expired&limit=25"
        req = urllib.request.Request(url, headers=headers)

        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                records: List[PatentRecord] = []
                for item in data.get("results", []):
                    rec = self._parse_uspto_item(item)
                    if rec:
                        records.append(rec)
                return records
        except Exception as e:
            logger.warning("USPTO API query failed (%s); falling back to mock generator", e)
            return self.generate_mock_patents()

    def _parse_uspto_item(self, item: Dict[str, Any]) -> Optional[PatentRecord]:
        try:
            p_num = item.get("patentNumber") or f"US{item.get('applicationNumberText', '0000000')}"
            title = item.get("inventionTitle", "Untitled Patent")
            abstract = item.get("abstractText", "No abstract available.")
            grant_str = item.get("grantDate", "2010-01-01")
            exp_str = item.get("expirationDate", "2026-09-01")
            status = item.get("status", "Expired - Fee Related")

            grant_d = datetime.strptime(grant_str, "%Y-%m-%d").date()
            exp_d = datetime.strptime(exp_str, "%Y-%m-%d").date()

            today = date.today()
            if (today - exp_d).days >= 30:
                cond = ExpirationCondition.CONDITION_A_LAPSED_EARLY
            else:
                cond = ExpirationCondition.CONDITION_B_STATUTORY_20YR

            ipc = item.get("ipcClassifications", ["H01M", "G06F"])
            artifacts = ArtifactLinks(
                google_patents=f"https://patents.google.com/patent/{p_num}/en",
                uspto_url=f"https://ppubs.uspto.gov/pubwebapp/static/pages/landing.html",
                ipc_codes=ipc,
            )

            return PatentRecord(
                patent_number=p_num,
                title=title,
                abstract=abstract,
                grant_date=grant_d,
                expiration_date=exp_d,
                status=status,
                fee_window="7.5-year",
                condition=cond,
                ipc_codes=ipc,
                artifacts=artifacts,
            )
        except Exception as err:
            logger.debug("Failed to parse USPTO raw item: %s", err)
            return None

    def generate_mock_patents(self) -> List[PatentRecord]:
        """Generates realistic high-value utility patents for testing and offline execution."""
        today = date.today()

        mock_templates = [
            {
                "patent_number": "US10842100",
                "title": "US10842100 - Autonomous Multi-Rotor Drone Obstacle Avoidance via Stereo Optical Flow",
                "abstract": "A real-time collision prevention architecture for unmanned aerial vehicles utilizing dual stereo vision sensors and optical flow velocity vectors to compute dynamic collision cones without GPS.",
                "days_offset": -65,  # 65 days ago (Condition A: 30-180 days)
                "status": "Expired - Fee Related",
                "fee_window": "7.5-year maintenance window",
                "condition": ExpirationCondition.CONDITION_A_LAPSED_EARLY,
                "ipc": ["B64C 39/02", "G05D 1/00", "G06T 7/20"],
                "assignee": "AeroDynamics Intelligence LLC",
                "claims": [
                    "1. An autonomous aerial vehicle navigation apparatus comprising dual stereo cameras and optical flow divergence calculators to command avoidance thrust within 15 milliseconds of obstacle vector detection.",
                    "12. The apparatus of claim 1 wherein collision cones are calculated across 360-degree azimuth without external GNSS signals."
                ]
            },
            {
                "patent_number": "US10492811",
                "title": "US10492811 - Solid-State Lithium Battery Composite Ceramic Garnet Electrolyte",
                "abstract": "High-conductivity solid electrolyte material comprising lithium-stuffed garnet oxides (Li7La3Zr2O12) doped with tantalum and aluminum, exhibiting room-temperature ionic conductivity exceeding 1.2 mS/cm and dendrite suppression.",
                "days_offset": -110,  # 110 days ago (Condition A: 30-180 days)
                "status": "Expired - Fee Related",
                "fee_window": "3.5-year maintenance window",
                "condition": ExpirationCondition.CONDITION_A_LAPSED_EARLY,
                "ipc": ["H01M 10/0562", "C04B 35/48", "H01M 4/13"],
                "assignee": "SolidEnergy Materials Corp",
                "claims": [
                    "1. A solid lithium battery electrolyte structure comprising a sintered ceramic pellet of Li6.4La3Zr1.4Ta0.6O12 having grain boundary impedance under 15 Ohm-cm2 at 25 degrees Celsius.",
                    "8. The electrolyte of claim 1 coated with an atomic-layer deposited alumina interface facing metallic lithium."
                ]
            },
            {
                "patent_number": "US7120489",
                "title": "US7120489 - Nanoparticle Lipid Envelope for Targeted mRNA Delivery",
                "abstract": "An ionizable cationic lipid formulation comprising four-component lipid nanoparticles (LNPs) capable of stable encapsulation and cytosolic release of modified messenger RNA molecules in human hepatocytes.",
                "days_offset": 25,  # +25 days in future (Condition B: within 60 days)
                "status": "Active - Expiring Soon",
                "fee_window": "20-year statutory term expiration",
                "condition": ExpirationCondition.CONDITION_B_STATUTORY_20YR,
                "ipc": ["A61K 9/127", "A61K 48/00", "C12N 15/88"],
                "assignee": "BioVanguard Therapeutics",
                "claims": [
                    "1. A lipid nanoparticle delivery system comprising an ionizable amine lipid, a phospholipid, cholesterol, and a PEG-lipid conjugate encapsulating at least one therapeutic mRNA sequence.",
                    "14. The system of claim 1 wherein the diameter of said nanoparticle is between 60 nm and 120 nm."
                ]
            },
            {
                "patent_number": "US7099912",
                "title": "US7099912 - Distributed Memory Cache Invalidation and Vector Indexing Protocol",
                "abstract": "A low-latency distributed cache synchronization technique using consistent hashing rings and lock-free vector timestamp propagation for high-throughput database sharding.",
                "days_offset": 45,  # +45 days in future (Condition B: within 60 days)
                "status": "Active - Expiring Soon",
                "fee_window": "20-year statutory term expiration",
                "condition": ExpirationCondition.CONDITION_B_STATUTORY_20YR,
                "ipc": ["G06F 12/08", "G06F 16/90", "H04L 67/10"],
                "assignee": "CloudScale Systems Inc",
                "claims": [
                    "1. A method for invalidating cached records across an N-node cluster using bloom filter bloom vector diffs transmitted asynchronously over zero-copy ring buffers."
                ]
            }
        ]

        patents: List[PatentRecord] = []
        for t in mock_templates:
            exp_date = today + timedelta(days=t["days_offset"])
            # Approximate 20-year term for grant date
            grant_date = exp_date - timedelta(days=365 * 15)

            p_num = t["patent_number"]
            artifacts = ArtifactLinks(
                google_patents=f"https://patents.google.com/patent/{p_num}/en",
                uspto_url="https://ppubs.uspto.gov/pubwebapp/static/pages/landing.html",
                ipc_codes=t["ipc"],
            )

            record = PatentRecord(
                patent_number=p_num,
                title=t["title"],
                abstract=t["abstract"],
                grant_date=grant_date,
                expiration_date=exp_date,
                status=t["status"],
                fee_window=t["fee_window"],
                condition=t["condition"],
                ipc_codes=t["ipc"],
                assignee=t["assignee"],
                independent_claims=t["claims"],
                artifacts=artifacts,
            )
            patents.append(record)

        return patents

    def emit_event(self, patent: PatentRecord) -> bool:
        """Emits a structured patent event to the Rust Event Engine."""
        event_type = (
            "patent.expired"
            if patent.condition == ExpirationCondition.CONDITION_A_LAPSED_EARLY
            else "patent.expiring_soon"
        )

        payload_summary = (
            f"USPTO Utility Patent {patent.patent_number} ({patent.title}). "
            f"Status: {patent.status} ({patent.fee_window}). Expiration: {patent.expiration_date}. "
            f"IPC: {', '.join(patent.ipc_codes)}. Abstract: {patent.abstract}"
        )

        event_payload = {
            "payload": payload_summary,
            "metadata": {
                "workflow_id": "uspto_patents",
                "event_type": event_type,
                "patent_number": patent.patent_number,
                "title": patent.title,
                "condition": patent.condition.value,
                "patent_record": patent.model_dump(mode="json"),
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
                        patent.patent_number,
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
        patents = self.fetch_patents()
        count = 0
        for p in patents:
            if self.emit_event(p):
                count += 1
        return count

    def run_loop(self, interval_seconds: int = 60):
        """Continuously polls and emits events on an interval."""
        logger.info("Starting USPTO listener loop (interval: %ds)", interval_seconds)
        while True:
            try:
                count = self.run_once()
                if count > 0:
                    logger.info("Cycle completed: %d patent events emitted", count)
            except Exception as e:
                logger.error("Error in listener loop: %s", e)
            time.sleep(interval_seconds)


def main():
    parser = argparse.ArgumentParser(description="USPTO Patent Intelligence Listener")
    parser.add_argument("--engine-url", default=DEFAULT_ENGINE_URL, help="Event Engine base URL")
    parser.add_argument("--api-key", default=None, help="USPTO Open Data Portal API Key")
    parser.add_argument("--mock-only", action="store_true", help="Force mock generator mode")
    parser.add_argument("--once", action="store_true", help="Run once and exit")
    parser.add_argument("--interval", type=int, default=60, help="Poll interval in seconds")

    args = parser.parse_args()

    listener = UsptoPatentListener(
        engine_url=args.engine_url,
        api_key=args.api_key,
        mock_only=args.mock_only,
    )

    if args.once:
        emitted = listener.run_once()
        print(f"Emitted {emitted} patent events")
    else:
        listener.run_loop(args.interval)


if __name__ == "__main__":
    main()
