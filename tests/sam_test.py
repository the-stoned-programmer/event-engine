#!/usr/bin/env python3
"""
Automated unit tests for SAM.gov Federal Contract Intelligence workflow:
- Posting window and NAICS / Set-Aside filtering
- Mock opportunity generator verification
- SAM.gov worker synthesis and SQLite system_outputs persistence
"""

import json
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, timedelta

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from schemas.sam import ContractArtifacts, ContractRecord
from listeners.sam_listener import SamGovContractListener
from workers.sam_worker import SamGovContractWorker


class TestSamGovFiltering(unittest.TestCase):
    def setUp(self):
        self.today = date.today()
        self.artifacts = ContractArtifacts(
            sam_gov_url="https://sam.gov/opp/W9124D24R0001/view",
            attachments=[],
            poc_email="contracting@army.mil",
            naics_code="541512",
        )

    def test_naics_and_set_aside_filtering(self):
        """Test target NAICS codes and set-aside qualification."""
        # 1. Target tech NAICS (541512)
        rec_tech = ContractRecord(
            notice_id="sam-1",
            solicitation_number="SOL-001",
            title="Cloud Architecture",
            agency="Department of Defense",
            posted_date=self.today,
            procurement_type="o",
            naics_code="541512",
            set_aside="None",
            description="Cloud engineering",
            artifacts=self.artifacts,
        )
        self.assertTrue(rec_tech.is_target_naics())
        self.assertTrue(rec_tech.is_posted_within_window(self.today))

        # 2. Non-target NAICS without set-aside
        rec_non_target = ContractRecord(
            notice_id="sam-2",
            solicitation_number="SOL-002",
            title="Soybean Supply",
            agency="USDA",
            posted_date=self.today,
            procurement_type="o",
            naics_code="111110",
            set_aside="None",
            description="Agriculture commodity",
            artifacts=self.artifacts,
        )
        self.assertFalse(rec_non_target.is_target_naics())

    def test_posting_date_window(self):
        """Test posted date window (NOW - 1 day to NOW)."""
        # Valid posted yesterday
        rec_yesterday = ContractRecord(
            notice_id="sam-3",
            solicitation_number="SOL-003",
            title="Cyber Defense",
            agency="DHS",
            posted_date=self.today - timedelta(days=1),
            procurement_type="o",
            naics_code="541519",
            description="Cyber telemetry",
            artifacts=self.artifacts,
        )
        self.assertTrue(rec_yesterday.is_posted_within_window(self.today, max_days=2))

        # Stale posted 10 days ago
        rec_stale = ContractRecord(
            notice_id="sam-4",
            solicitation_number="SOL-004",
            title="Old Solicitation",
            agency="DHS",
            posted_date=self.today - timedelta(days=10),
            procurement_type="o",
            naics_code="541519",
            description="Old",
            artifacts=self.artifacts,
        )
        self.assertFalse(rec_stale.is_posted_within_window(self.today, max_days=2))

    def test_mock_opportunity_generator(self):
        """Verify mock generator generates qualified federal contracts."""
        listener = SamGovContractListener(mock_only=True)
        opps = listener.fetch_opportunities()

        self.assertGreaterEqual(len(opps), 3)
        for opp in opps:
            self.assertIn(opp.procurement_type, ("o", "p", "k"))
            self.assertTrue(opp.is_target_naics() or (opp.set_aside and opp.set_aside != "None"))
            self.assertTrue(opp.artifacts.sam_gov_url.startswith("https://sam.gov/opp/"))


class TestSamWorkerSynthesis(unittest.TestCase):
    def setUp(self):
        self.temp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self.temp_db.name
        self.temp_db.close()

    def tearDown(self):
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def test_worker_processing_and_sqlite_persistence(self):
        """Verify worker processes SAM task and writes to system_outputs."""
        worker = SamGovContractWorker(
            db_path=self.db_path,
            engine_url="http://127.0.0.1:54321",
            ollaya_url="http://127.0.0.1:54321",
        )

        metadata = {
            "workflow_id": "sam_gov_contracts",
            "event_type": "contract.solicitation",
            "contract_record": {
                "notice_id": "opp-test-1",
                "solicitation_number": "W9124D24R0001",
                "title": "W9124D24R0001 - Enterprise Multi-Cloud Migration",
                "agency": "Department of the Army / DISA",
                "naics_code": "541512",
                "set_aside": "Total Small Business Set-Aside",
                "description": "Tactical data center modernization into IL5/IL6 multi-cloud containerized environments.",
                "artifacts": {
                    "sam_gov_url": "https://sam.gov/opp/W9124D24R0001/view",
                    "attachments": [],
                    "poc_email": "contracting@army.mil",
                    "naics_code": "541512",
                    "set_aside": "Total Small Business"
                }
            }
        }

        success = worker.process_task("task-sam-1", "Test procurement payload", json.dumps(metadata))
        self.assertTrue(success)

        # Verify record in SQLite system_outputs
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM system_outputs WHERE id = 'out-w9124d24r0001'").fetchone()

        self.assertIsNotNone(row, "system_outputs record must exist")
        self.assertEqual(row["workflow_id"], "sam_gov_contracts")
        self.assertEqual(row["title"], "W9124D24R0001 - Enterprise Multi-Cloud Migration")
        self.assertIn(row["assigned_tier"], ["tier_1", "tier_2", "tier_3"])

        # Verify capture report sections
        md = row["rich_content_markdown"]
        self.assertIn("## Scope & Objectives", md)
        self.assertIn("## Key Requirements & Eligibility", md)
        self.assertIn("## Action Plan", md)

        conn.close()


if __name__ == "__main__":
    unittest.main()
