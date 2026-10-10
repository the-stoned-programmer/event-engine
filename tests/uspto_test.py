#!/usr/bin/env python3
"""
Automated unit tests for USPTO Patent Intelligence workflow:
- Condition A (Lapsed Early) and Condition B (20-Year Statutory Expiration) filters
- Mock patent generator verification
- Patent worker synthesis and SQLite system_outputs persistence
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

from schemas.patent import ArtifactLinks, ExpirationCondition, PatentRecord
from listeners.uspto_listener import UsptoPatentListener
from workers.patent_worker import PatentIntelligenceWorker


class TestUsptoFiltering(unittest.TestCase):
    def setUp(self):
        self.today = date.today()
        self.artifacts = ArtifactLinks(
            google_patents="https://patents.google.com/patent/US10000000/en",
            uspto_url="https://ppubs.uspto.gov",
            ipc_codes=["G06F", "H01M"],
        )

    def test_condition_a_lapsed_early(self):
        """Condition A: Lapsed 30-180 days ago due to fee expiration."""
        # 1. Valid lapse 60 days ago
        p_valid = PatentRecord(
            patent_number="US10000001",
            title="Valid Lapsed Patent",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 4),
            expiration_date=self.today - timedelta(days=60),
            status="Expired - Fee Related",
            condition=ExpirationCondition.CONDITION_A_LAPSED_EARLY,
            artifacts=self.artifacts,
        )
        self.assertTrue(p_valid.is_condition_a_valid(self.today))

        # 2. Too fresh (15 days ago - grace period open)
        p_too_fresh = PatentRecord(
            patent_number="US10000002",
            title="Too Fresh Lapse",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 4),
            expiration_date=self.today - timedelta(days=15),
            status="Expired - Fee Related",
            condition=ExpirationCondition.CONDITION_A_LAPSED_EARLY,
            artifacts=self.artifacts,
        )
        self.assertFalse(p_too_fresh.is_condition_a_valid(self.today))

        # 3. Too old (200 days ago - stale)
        p_too_old = PatentRecord(
            patent_number="US10000003",
            title="Too Old Lapse",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 4),
            expiration_date=self.today - timedelta(days=200),
            status="Expired - Fee Related",
            condition=ExpirationCondition.CONDITION_A_LAPSED_EARLY,
            artifacts=self.artifacts,
        )
        self.assertFalse(p_too_old.is_condition_a_valid(self.today))

        # 4. Wrong status (Active)
        p_active = PatentRecord(
            patent_number="US10000004",
            title="Active Patent",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 4),
            expiration_date=self.today - timedelta(days=60),
            status="Active",
            condition=ExpirationCondition.CONDITION_A_LAPSED_EARLY,
            artifacts=self.artifacts,
        )
        self.assertFalse(p_active.is_condition_a_valid(self.today))

    def test_condition_b_statutory_20yr(self):
        """Condition B: Expiring within NOW + 60 days."""
        # 1. Valid expiring in 30 days
        p_valid = PatentRecord(
            patent_number="US70000001",
            title="Expiring Soon",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 18),
            expiration_date=self.today + timedelta(days=30),
            status="Active - Expiring Soon",
            condition=ExpirationCondition.CONDITION_B_STATUTORY_20YR,
            artifacts=self.artifacts,
        )
        self.assertTrue(p_valid.is_condition_b_valid(self.today))

        # 2. Too far out (expiring in 90 days)
        p_far = PatentRecord(
            patent_number="US70000002",
            title="Expiring Far Out",
            abstract="Sample abstract",
            grant_date=self.today - timedelta(days=365 * 18),
            expiration_date=self.today + timedelta(days=90),
            status="Active - Expiring Soon",
            condition=ExpirationCondition.CONDITION_B_STATUTORY_20YR,
            artifacts=self.artifacts,
        )
        self.assertFalse(p_far.is_condition_b_valid(self.today))

    def test_mock_patent_generator(self):
        """Verify mock generator generates qualified patents for both conditions."""
        listener = UsptoPatentListener(mock_only=True)
        patents = listener.fetch_patents()

        self.assertGreaterEqual(len(patents), 2)
        cond_a_found = any(p.condition == ExpirationCondition.CONDITION_A_LAPSED_EARLY for p in patents)
        cond_b_found = any(p.condition == ExpirationCondition.CONDITION_B_STATUTORY_20YR for p in patents)

        self.assertTrue(cond_a_found, "Must include Condition A (Lapsed Early)")
        self.assertTrue(cond_b_found, "Must include Condition B (Statutory 20-Yr Term)")

        # Verify Google Patents link formatting
        for p in patents:
            self.assertTrue(p.artifacts.google_patents.startswith("https://patents.google.com/patent/"))
            self.assertTrue(len(p.ipc_codes) > 0)


class TestPatentWorkerSynthesis(unittest.TestCase):
    def setUp(self):
        self.temp_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self.temp_db.name
        self.temp_db.close()

    def tearDown(self):
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def test_worker_processing_and_sqlite_persistence(self):
        """Verify worker processes patent task and writes to system_outputs."""
        worker = PatentIntelligenceWorker(
            db_path=self.db_path,
            engine_url="http://127.0.0.1:54321",  # non-existent mock engine URL
            ollaya_url="http://127.0.0.1:54321",
        )

        metadata = {
            "workflow_id": "uspto_patents",
            "event_type": "patent.expired",
            "patent_record": {
                "patent_number": "US10842100",
                "title": "US10842100 - Autonomous Multi-Rotor Drone Obstacle Avoidance",
                "abstract": "A real-time collision prevention architecture for unmanned aerial vehicles.",
                "ipc_codes": ["B64C 39/02", "G05D 1/00"],
                "independent_claims": [
                    "1. An autonomous aerial vehicle navigation apparatus comprising dual stereo cameras..."
                ],
                "artifacts": {
                    "google_patents": "https://patents.google.com/patent/US10842100/en",
                    "uspto_url": "https://ppubs.uspto.gov",
                    "ipc_codes": ["B64C 39/02"]
                }
            }
        }

        success = worker.process_task("task-test-1", "Test payload", json.dumps(metadata))
        self.assertTrue(success)

        # Verify record in SQLite system_outputs
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM system_outputs WHERE id = 'out-us10842100'").fetchone()

        self.assertIsNotNone(row, "system_outputs record must exist")
        self.assertEqual(row["workflow_id"], "uspto_patents")
        self.assertEqual(row["title"], "US10842100 - Autonomous Multi-Rotor Drone Obstacle Avoidance")
        self.assertIn(row["assigned_tier"], ["tier_1", "tier_2"])

        # Verify required report markdown sections
        md = row["rich_content_markdown"]
        self.assertIn("## Core Innovation", md)
        self.assertIn("## Commercial Opportunity", md)
        self.assertIn("## Key Claims Breakdown", md)

        conn.close()


if __name__ == "__main__":
    unittest.main()
