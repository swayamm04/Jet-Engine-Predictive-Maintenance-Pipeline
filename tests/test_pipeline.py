import ast
import asyncio
import glob
import json
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

import dashboard_api
import streaming_inference


class TestJetEnginePipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        cls.model_path = os.path.join(cls.repo_root, "models", "xgboost_fd001.json")
        cls.test_data_path = os.path.join(cls.repo_root, "Data", "raw", "NASA", "test_FD001.txt")
        cls.spark = streaming_inference.create_spark_session(
            app_name="NASA-Streaming-Inference-Test",
            include_kafka=False,
        )
        cls.model = streaming_inference.load_xgboost_model(cls.model_path)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_model_feature_names_match_pipeline(self):
        self.assertEqual(len(streaming_inference.MODEL_FEATURES), 69)
        self.assertEqual(list(self.model.feature_names_in_), streaming_inference.MODEL_FEATURES)

    def test_notebooks_valid_json_and_streaming_nb_syntax(self):
        nb_paths = glob.glob(os.path.join(self.repo_root, "Notebook", "*.ipynb"))
        self.assertGreaterEqual(len(nb_paths), 7)
        for path in nb_paths:
            with open(path, "r", encoding="utf-8") as f:
                nb = json.load(f)
            self.assertIn("cells", nb)

        nb06_path = os.path.join(self.repo_root, "Notebook", "06_streaming_inference.ipynb")
        with open(nb06_path, "r", encoding="utf-8") as f:
            nb06 = json.load(f)
        for idx, cell in enumerate(nb06["cells"]):
            if cell.get("cell_type") == "code":
                src = "".join(cell.get("source", []))
                if src.strip():
                    ast.parse(src, filename=f"06_streaming_inference.ipynb#cell_{idx}")

    def test_end_to_end_micro_batch_medallion_and_agent(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            delta_dir = os.path.join(tmpdir, "delta")
            work_orders_dir = os.path.join(tmpdir, "work_orders")

            # Read first 20 rows of unit 1 from test_FD001.txt and split across two batches
            with open(self.test_data_path, "r", encoding="utf-8") as f:
                lines = [line.strip() for _, line in zip(range(20), f) if line.strip()]

            batch1_df = self.spark.createDataFrame(pd.DataFrame({"value": lines[:8]}))
            batch2_df = self.spark.createDataFrame(pd.DataFrame({"value": lines[8:]}))

            agent = streaming_inference.MaintenanceAgent(output_dir=work_orders_dir)
            # Use high threshold in test so unit 1 deterministically triggers a work order
            processor = streaming_inference.StreamingPipelineProcessor(
                spark=self.spark,
                xgb_model=self.model,
                agent=agent,
                delta_dir=delta_dir,
                rul_threshold=500.0,
            )

            res1 = processor.process_micro_batch(batch1_df, batch_id=0)
            self.assertIsNotNone(res1)
            self.assertEqual(len(res1), 4)  # cycles 5..8

            res2 = processor.process_micro_batch(batch2_df, batch_id=1)
            self.assertIsNotNone(res2)
            # Cross-batch history buffer keeps cycles 9..20 (all 12 rows scored!)
            self.assertEqual(len(res2), 12)
            self.assertTrue((res2["Predicted_RUL"] >= 0).all())

            # Verify Bronze, Silver, Gold Delta tables were written
            self.assertEqual(self.spark.read.format("delta").load(os.path.join(delta_dir, "bronze")).count(), 20)
            self.assertEqual(self.spark.read.format("delta").load(os.path.join(delta_dir, "silver")).count(), 16)
            self.assertEqual(self.spark.read.format("delta").load(os.path.join(delta_dir, "gold")).count(), 16)

            # Verify deduplicated work order was generated
            ticket_files = glob.glob(os.path.join(work_orders_dir, "*.json"))
            self.assertEqual(len(ticket_files), 1)
            with open(ticket_files[0], "r", encoding="utf-8") as f:
                ticket = json.load(f)
            self.assertEqual(ticket["unit_id"], 1)
            self.assertEqual(ticket["status"], "OPEN")

            # Restarting MaintenanceAgent should load existing active tickets and avoid duplicates
            restarted_agent = streaming_inference.MaintenanceAgent(output_dir=work_orders_dir)
            self.assertIn(1, restarted_agent.active_tickets)

    def test_dashboard_api_endpoints(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            sample_ticket = {
                "ticket_id": "WO-U42-20261227_120000",
                "priority": "CRITICAL",
                "unit_id": 42,
                "failure_detected_at_cycle": 120,
                "predicted_remaining_useful_life": 18.5,
                "action_required": "Inspect T50",
                "status": "OPEN",
                "generated_by": "Autonomous Agent",
            }
            with open(os.path.join(tmpdir, "WORK_ORDER_Unit_42_20261227_120000.json"), "w", encoding="utf-8") as f:
                json.dump(sample_ticket, f)

            with patch.object(dashboard_api, "WORK_ORDERS_DIR", tmpdir):
                self.assertEqual(dashboard_api.health_check(), {"status": "ok"})
                html = asyncio.run(dashboard_api.read_root())
                self.assertIn("Autonomous Fleet Health", html)

                res = dashboard_api.get_tickets()
                self.assertEqual(res["total_count"], 1)
                self.assertEqual(res["tickets"][0]["unit_id"], 42)

                updated = dashboard_api.update_ticket_status(
                    "WO-U42-20261227_120000",
                    dashboard_api.TicketStatusUpdate(status="ACKNOWLEDGED"),
                )
                self.assertEqual(updated["ticket"]["status"], "ACKNOWLEDGED")

                export_resp = dashboard_api.export_tickets_csv()
                self.assertEqual(export_resp.media_type, "text/csv")

                step_status = dashboard_api.step_demo(
                    dashboard_api.DemoConfig(dataset="test_FD001.txt", rul_threshold=150.0, batch_units=5)
                )
                self.assertEqual(step_status["processed_units"], 5)
                self.assertGreaterEqual(dashboard_api.get_tickets()["total_count"], 2)

                cleared = dashboard_api.clear_tickets()
                self.assertEqual(cleared["status"], "success")
                self.assertEqual(dashboard_api.get_tickets()["total_count"], 0)


if __name__ == "__main__":
    unittest.main()
