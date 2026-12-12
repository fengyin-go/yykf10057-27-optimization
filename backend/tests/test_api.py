"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    QueueReceive,
    Receipt,
    RecallRequest,
    STATE_DELIVERED,
    STATE_DONE,
    STATE_PENDING,
    STATE_RECALLED,
    acknowledge,
    claim,
    enqueue,
    jobs,
    receive,
    recall_delivery,
    recall_receipt,
    trace,
    workbench,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = str(Path(temp) / "deliveries.db")
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": self.db_path}))

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()


class RecallFlowTests(unittest.TestCase):
    """撤回待领消息、撤回回执、旧消息拦截、更正版独立租约与工作台关联。"""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = str(Path(temp) / "deliveries.db")
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": self.db_path}))

    # ---------- 基础状态流转 ----------

    def test_pending_message_can_be_recalled_and_never_reclaimed(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        result = recall_delivery(RecallRequest(reference="N1", reason="内容需更正"))
        self.assertEqual(result["state"], STATE_RECALLED)
        self.assertTrue(result["receipt"].startswith("RC-"))
        self.assertFalse(result["replayed"])

        listed = jobs(reference="N1")[0]
        self.assertEqual(listed["state"], STATE_RECALLED)
        self.assertTrue(listed["recalled"])
        # 撤回的消息不得再出现在待领池。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-9"))
        self.assertEqual(error.exception.status_code, 409)

    def test_recall_replay_returns_original_result(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        first = recall_delivery(RecallRequest(reference="N1", reason="第一次撤回"))
        again = recall_delivery(RecallRequest(reference="N1", reason="重发撤回"))
        self.assertEqual(again["receipt"], first["receipt"])
        self.assertTrue(again["replayed"])
        self.assertEqual(recall_receipt("N1")["receipt"], first["receipt"])

    def test_receive_then_recall_is_allowed_for_queued_only_message(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        answer = receive(QueueReceive(worker="receiver-1", reference="N1"))
        # 只有排队收件答复、尚未实际领取，仍可撤回。
        result = recall_delivery(RecallRequest(reference="N1"))
        self.assertEqual(result["state"], STATE_RECALLED)
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-2", receive_token=answer["receive_token"]))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(error.exception.detail["recall_receipt"], result["receipt"])

    def test_claim_with_stale_receive_token_is_blocked_by_receipt(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        answer = receive(QueueReceive(worker="receiver-1", reference="N1"))
        recall_delivery(RecallRequest(reference="N1", replacement="N2"))
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-3", receive_token=answer["receive_token"]))
        block = error.exception.detail
        self.assertEqual(block["reference"], "N1")
        self.assertEqual(block["state"], STATE_RECALLED)
        self.assertEqual(block["replacement"], "N2")

    # ---------- 已实际交付：保留最后一次签收，不能撤回/退回 ----------

    def test_delivered_message_cannot_be_recalled_but_keeps_last_ack(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        lease = claim(Lease(worker="node-1"))
        with self.assertRaises(HTTPException) as error:
            recall_delivery(RecallRequest(reference="N1"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(error.exception.detail["state"], STATE_DELIVERED)
        # 已经明确交付给节点的消息允许保留最后一次签收。
        ack = acknowledge(lease["id"], Receipt(token=lease["token"]))
        self.assertEqual(ack["state"], STATE_DONE)
        with self.assertRaises(HTTPException):
            recall_delivery(RecallRequest(reference="N1"))

    def test_delivered_message_does_not_return_to_pending_pool_after_lease_expires(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        lease = claim(Lease(worker="node-1"))
        # 租约到期：已实际送达的结果不能退回待领，新节点无法把它重新领走。
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE deliveries SET expires=? WHERE id=?",
                (time.time() - 1, lease["id"]),
            )
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-2"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(jobs(reference="N1")[0]["state"], STATE_DELIVERED)
        # 原租约 token 已失效，旧 token 签收被拒。
        with self.assertRaises(HTTPException):
            acknowledge(lease["id"], Receipt(token=lease["token"]))

    def test_expired_lease_can_be_released_then_reclaimed_in_place(self):
        enqueue(Delivery(reference="N1", message="旧版整改通知", report_ref="RPT-1"))
        answer = receive(QueueReceive(worker="receiver-1", reference="N1"))
        first = claim(Lease(worker="node-1", receive_token=answer["receive_token"]))
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE deliveries SET expires=? WHERE id=?",
                (time.time() - 1, first["id"]),
            )
        # 过期后凭原收件答复对同一条消息就地续约，状态仍是已领取，不会退回待领。
        second = claim(Lease(worker="node-1", receive_token=answer["receive_token"]))
        self.assertEqual(second["id"], first["id"])
        self.assertNotEqual(second["token"], first["token"])
        self.assertEqual(second["state"], STATE_DELIVERED)
        # 通用待领池里没有它，其它消息优先，且该消息不会被新节点重复承办。
        enqueue(Delivery(reference="N2", message="另一条", report_ref="RPT-2"))
        pooled = claim(Lease(worker="node-2"))
        self.assertEqual(pooled["reference"], "N2")
        acknowledge(second["id"], Receipt(token=second["token"]))
        self.assertEqual(jobs(reference="N1")[0]["state"], STATE_DONE)

    # ---------- D93 / D94 完整冲突场景 ----------

    def test_d93_d94_race_full_scenario(self):
        # 发送人投递旧版整改通知 D93。
        d93 = enqueue(
            Delivery(reference="D93", message="旧版整改通知", report_ref="RPT-D9")
        )
        # 接收方收到收件答复，但还没回复签收。
        answer = receive(QueueReceive(worker="receiver-A", reference="D93"))
        self.assertEqual(answer["reference"], "D93")

        # 接收方凭原答复实际领取：D93 已明确交付节点。
        lease93 = claim(Lease(worker="node-A", receive_token=answer["receive_token"]))
        self.assertEqual(lease93["reference"], "D93")
        self.assertEqual(lease93["state"], STATE_DELIVERED)

        # 发送人此时撤回 D93：已实际交付，撤回被拒绝，保留最后一次签收。
        with self.assertRaises(HTTPException) as blocked:
            recall_delivery(RecallRequest(reference="D93", replacement="D94"))
        self.assertEqual(blocked.exception.status_code, 409)

        # 发送人提交更正版 D94，关联原消息与同一整改报告，但不继承 D93 租约。
        d94 = enqueue(
            Delivery(
                reference="D94",
                message="更正版整改通知",
                report_ref="RPT-D9",
                supersedes="D93",
            )
        )
        self.assertEqual(d94["state"], STATE_PENDING)
        self.assertIsNone(d94["worker"])

        # 接收方用 D93 的原答复实际发签收：D93 保留最后一次签收。
        ack93 = acknowledge(d93["id"], Receipt(token=lease93["token"]))
        self.assertEqual(ack93["state"], STATE_DONE)

        # D94 真实领取与签收，获得自己的新租约，D93 的 token 不能核销 D94。
        lease94 = claim(Lease(worker="node-B"))
        self.assertEqual(lease94["reference"], "D94")
        self.assertNotEqual(lease94["token"], lease93["token"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(d94["id"], Receipt(token=lease93["token"]))
        self.assertEqual(error.exception.status_code, 409)
        ack94 = acknowledge(d94["id"], Receipt(token=lease94["token"]))
        self.assertEqual(ack94["state"], STATE_DONE)

        # 两笔业务编号各自独立可核实，不被同一报告编号混在一起。
        board = workbench("RPT-D9")[0]
        refs = {item["reference"]: item for item in board["items"]}
        self.assertEqual(set(refs), {"D93", "D94"})
        self.assertEqual(refs["D93"]["state"], STATE_DONE)
        self.assertTrue(refs["D93"]["delivered"])
        self.assertEqual(refs["D94"]["state"], STATE_DONE)
        self.assertEqual(refs["D94"]["supersedes"], "D93")
        self.assertEqual(refs["D93"]["replaced_by"], "D94")
        self.assertEqual(board["chain"], ["D93", "D94"])
        self.assertEqual(board["delivered_references"], ["D93", "D94"])

    def test_d93_queued_only_can_be_recalled_and_d94_delivered_instead(self):
        enqueue(
            Delivery(reference="D93", message="旧版整改通知", report_ref="RPT-D9")
        )
        # 只有排队收件答复、没有实际领取。
        receive(QueueReceive(worker="receiver-A", reference="D93"))
        recall = recall_delivery(
            RecallRequest(reference="D93", reason="撤回待领", replacement="D94")
        )
        self.assertEqual(recall["state"], STATE_RECALLED)
        self.assertEqual(recall["replacement"], "D94")

        d94 = enqueue(
            Delivery(
                reference="D94",
                message="更正版整改通知",
                report_ref="RPT-D9",
                supersedes="D93",
            )
        )
        lease = claim(Lease(worker="node-B"))
        self.assertEqual(lease["reference"], "D94")
        acknowledge(d94["id"], Receipt(token=lease["token"]))

        board = workbench("RPT-D9")[0]
        refs = {item["reference"]: item for item in board["items"]}
        # 旧通知未实际送达即被撤回，实际送达的是新通知。
        self.assertFalse(refs["D93"]["delivered"])
        self.assertTrue(refs["D93"]["recalled"])
        self.assertTrue(refs["D94"]["delivered"])
        self.assertEqual(refs["D94"]["state"], STATE_DONE)
        self.assertEqual(board["delivered_references"], ["D94"])
        self.assertEqual(board["recalled_references"], ["D93"])

    def test_duplicate_reference_keeps_idempotent_enqueue(self):
        item = Delivery(reference="DUP", message="相同内容", report_ref="RPT-X")
        first = enqueue(item)
        second = enqueue(item)
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(len(jobs()), 1)
        with self.assertRaises(HTTPException) as error:
            enqueue(Delivery(reference="DUP", message="不同内容", report_ref="RPT-X"))
        self.assertEqual(error.exception.status_code, 409)

    def test_correction_must_reference_existing_original(self):
        with self.assertRaises(HTTPException) as error:
            enqueue(
                Delivery(
                    reference="D94",
                    message="更正版",
                    report_ref="RPT-D9",
                    supersedes="D93",
                )
            )
        self.assertEqual(error.exception.status_code, 404)

    def test_trace_records_full_history_and_receipt(self):
        enqueue(Delivery(reference="D93", message="旧版", report_ref="RPT-D9"))
        answer = receive(QueueReceive(worker="receiver-A", reference="D93"))
        claim(Lease(worker="node-A", receive_token=answer["receive_token"]))
        history = trace("D93")
        events = [item["event"] for item in history["events"]]
        self.assertEqual(events, ["登记投递", "收件答复", "实际送达"])
        self.assertIsNone(history["recall_receipt"])

        # 另一条待领消息被撤回，轨迹包含撤回回执。
        enqueue(Delivery(reference="D95", message="待撤回", report_ref="RPT-D9"))
        recall_delivery(RecallRequest(reference="D95", reason="作废"))
        recalled = trace("D95")
        self.assertIn("撤回回执", [item["event"] for item in recalled["events"]])
        self.assertEqual(
            recalled["recall_receipt"]["receipt"], recalled["delivery"]["recall_receipt"]
        )

    def test_ack_on_recalled_message_is_rejected_with_receipt(self):
        enqueue(Delivery(reference="N1", message="旧版", report_ref="RPT-1"))
        # 制造一条被撤回且无 token 的记录。
        recall = recall_delivery(RecallRequest(reference="N1"))
        with self.assertRaises(HTTPException) as error:
            acknowledge(1, Receipt(token="anything"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(error.exception.detail["recall_receipt"], recall["receipt"])

    def test_done_acknowledgement_is_idempotent(self):
        enqueue(Delivery(reference="N1", message="旧版", report_ref="RPT-1"))
        lease = claim(Lease(worker="node-1"))
        acknowledge(lease["id"], Receipt(token=lease["token"]))
        again = acknowledge(lease["id"], Receipt(token=lease["token"]))
        self.assertEqual(again["state"], STATE_DONE)

    def test_receive_unknown_reference_returns_404(self):
        with self.assertRaises(HTTPException) as error:
            receive(QueueReceive(worker="node-1", reference="MISSING"))
        self.assertEqual(error.exception.status_code, 404)

    def test_jobs_filter_by_state_and_report(self):
        enqueue(Delivery(reference="A", message="a", report_ref="R"))
        enqueue(Delivery(reference="B", message="b", report_ref="R"))
        recall_delivery(RecallRequest(reference="A"))
        pending = jobs(state=STATE_PENDING)
        self.assertEqual([row["reference"] for row in pending], ["B"])
        report_rows = jobs(report_ref="R")
        self.assertEqual({row["reference"] for row in report_rows}, {"A", "B"})


class LegacySchemaMigrationTests(unittest.TestCase):
    """老版 deliveries 表（只有 done/expires）启动后按新状态机迁移。"""

    def test_legacy_rows_are_backfilled_and_delivered_stays_out_of_pool(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        db_path = str(Path(temp) / "legacy.db")
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                "CREATE TABLE deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, "
                "message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "INSERT INTO deliveries(reference, message, done, expires) VALUES (?, ?, 1, ?)",
                ("OLD-DONE", "已完成旧消息", time.time()),
            )
            conn.execute(
                "INSERT INTO deliveries(reference, message, done, expires) VALUES (?, ?, 0, ?)",
                ("OLD-LEASE", "已发租约旧消息", time.time()),
            )
            conn.execute(
                "INSERT INTO deliveries(reference, message, done) VALUES (?, ?, 0)",
                ("OLD-PENDING", "待领旧消息"),
            )
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": db_path}))

        by_ref = {row["reference"]: row for row in jobs()}
        self.assertEqual(by_ref["OLD-DONE"]["state"], STATE_DONE)
        # 老库里发过租约的消息迁移为已领取，不会退回待领池被重复领取。
        self.assertEqual(by_ref["OLD-LEASE"]["state"], STATE_DELIVERED)
        self.assertTrue(by_ref["OLD-LEASE"]["delivered"])
        self.assertEqual(by_ref["OLD-PENDING"]["state"], STATE_PENDING)

        lease = claim(Lease(worker="node-new"))
        self.assertEqual(lease["reference"], "OLD-PENDING")


if __name__ == "__main__":
    unittest.main()
