"""Durable handoff queue with withdrawal receipts and rectification traceability.

Each acquisition, acknowledgement and withdrawal runs inside one write
transaction, so a claiming node can never observe a half-applied recall. A
delivery moves through 待领取 → 已领取 → 已完成; a delivery that has never been
handed to a node may be withdrawn to 已撤回.

Rules enforced here:

* 待领取 messages (queue-level 收件答复 only) can be withdrawn; the withdrawal
  produces a durable 撤回回执.
* A message already delivered to a node keeps its last chance to be signed for
  and can never fall back into the claiming pool, even after its lease expires.
* A recalled message is filtered out of every claim path, and a claim carrying
  an old queue answer is rejected with the recall receipt.
* A corrected delivery is a brand-new row under another business number: it gets
  a fresh lease/token and never inherits the withdrawn message's lease.
* Original message and correction stay linked through 整改报告编号 / 替代关系 so
  the rectification workbench can verify each business number separately.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60

STATE_PENDING = "待领取"
STATE_DELIVERED = "已领取"
STATE_DONE = "已完成"
STATE_RECALLED = "已撤回"

# 旧版 deliveries 表上增量补齐的列，老库启动时自动 ALTER 迁移。
ADDED_COLUMNS = [
    ("state", "TEXT"),
    ("report_ref", "TEXT"),
    ("supersedes", "TEXT"),
    ("replaced_by", "TEXT"),
    ("received_by", "TEXT"),
    ("received_at", "REAL"),
    ("delivered_at", "REAL"),
    ("recalled_at", "REAL"),
    ("recall_reason", "TEXT"),
    ("recall_receipt", "TEXT"),
]


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    report_ref: str | None = Field(default=None, max_length=100)
    supersedes: str | None = Field(default=None, max_length=100)
    reason: str | None = Field(default=None, max_length=500)


class QueueReceive(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reference: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    receive_token: str | None = Field(default=None, max_length=120)


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class RecallRequest(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reason: str | None = Field(default=None, max_length=500)
    replacement: str | None = Field(default=None, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            # 建表属于 DDL，不会在 sqlite3 旧版隔离模式下隐式开启事务；
            # 结构迁移（含 DML）放到下面的显式写事务里执行。
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS deliveries (
                    id INTEGER PRIMARY KEY,
                    reference TEXT UNIQUE NOT NULL,
                    message TEXT NOT NULL,
                    worker TEXT,
                    token TEXT,
                    expires REAL,
                    done INTEGER NOT NULL DEFAULT 0,
                    state TEXT,
                    report_ref TEXT,
                    supersedes TEXT,
                    replaced_by TEXT,
                    received_by TEXT,
                    received_at REAL,
                    delivered_at REAL,
                    recalled_at REAL,
                    recall_reason TEXT,
                    recall_receipt TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS delivery_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    delivery_id INTEGER NOT NULL,
                    event TEXT NOT NULL,
                    at REAL NOT NULL,
                    detail TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS recall_receipts (
                    receipt TEXT PRIMARY KEY,
                    reference TEXT NOT NULL,
                    delivery_id INTEGER NOT NULL,
                    report_ref TEXT,
                    supersedes TEXT,
                    replaced_by TEXT,
                    reason TEXT,
                    recalled_at REAL NOT NULL
                )
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            existing = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
            for name, decl in ADDED_COLUMNS:
                if name not in existing:
                    conn.execute(f"ALTER TABLE deliveries ADD COLUMN {name} {decl}")
            # 老数据回填显式状态：已签收的保持完成，曾经发过租约的视为已实际交付，
            # 其余回到待领取。撤回态是新状态，老库不存在。
            conn.execute(
                """
                UPDATE deliveries
                   SET state = CASE
                         WHEN done = 1 THEN '已完成'
                         WHEN expires IS NOT NULL THEN '已领取'
                         ELSE '待领取'
                       END,
                       delivered_at = COALESCE(delivered_at, expires)
                 WHERE state IS NULL
                """
            )
            yield conn
    finally:
        conn.close()


def record_event(conn, delivery_id: int, event: str, detail: str | None = None) -> None:
    conn.execute(
        "INSERT INTO delivery_events(delivery_id, event, at, detail) VALUES (?,?,?,?)",
        (delivery_id, event, time.time(), detail),
    )


def state_of(row: sqlite3.Row) -> str:
    if row["state"]:
        return row["state"]
    if row["done"]:
        return STATE_DONE
    if row["expires"]:
        return STATE_DELIVERED
    return STATE_PENDING


def public(row: sqlite3.Row) -> dict:
    state = state_of(row)
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        report_ref=row["report_ref"],
        supersedes=row["supersedes"],
        replaced_by=row["replaced_by"],
        received_by=row["received_by"],
        received_at=row["received_at"],
        delivered_at=row["delivered_at"],
        recalled_at=row["recalled_at"],
        recall_reason=row["recall_reason"],
        recall_receipt=row["recall_receipt"],
        delivered=bool(row["delivered_at"]),
        recalled=state == STATE_RECALLED,
    )


def recall_block(row: sqlite3.Row) -> dict:
    """构造领取端/签收端拦截旧消息时需要带回的撤回回执信息。"""
    return {
        "message": f"消息 {row['reference']} 已撤回，不得继续承办",
        "reference": row["reference"],
        "state": STATE_RECALLED,
        "recall_receipt": row["recall_receipt"],
        "recalled_at": row["recalled_at"],
        "replacement": row["replaced_by"],
        "report_ref": row["report_ref"],
    }


def receipt_body(conn, row: sqlite3.Row, replayed: bool) -> dict:
    return dict(
        reference=row["reference"],
        state=STATE_RECALLED,
        receipt=row["recall_receipt"],
        report_ref=row["report_ref"],
        supersedes=row["supersedes"],
        replacement=row["replaced_by"],
        reason=row["recall_reason"],
        recalled_at=row["recalled_at"],
        replayed=replayed,
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        if item.supersedes:
            original = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (item.supersedes,)
            ).fetchone()
            if original is None:
                raise HTTPException(404, f"原消息 {item.supersedes} 不存在，无法关联更正版")
        cursor = conn.execute(
            """
            INSERT INTO deliveries(reference, message, state, report_ref, supersedes)
            VALUES (?,?,?,?,?)
            ON CONFLICT(reference) DO NOTHING
            """,
            (item.reference, item.message, STATE_PENDING, item.report_ref, item.supersedes),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        if cursor.rowcount > 0:
            if item.supersedes:
                conn.execute(
                    "UPDATE deliveries SET replaced_by=? WHERE reference=?",
                    (item.reference, item.supersedes),
                )
                record_event(
                    conn, row["id"], "登记更正版",
                    f"替代原消息 {item.supersedes}；整改报告 {item.report_ref or '-'}",
                )
            else:
                record_event(conn, row["id"], "登记投递", f"整改报告 {item.report_ref or '-'}")
        return public(row)


@router.get("/jobs")
def jobs(
    reference: str | None = None,
    report_ref: str | None = None,
    state: str | None = None,
):
    clauses, params = [], []
    if reference:
        clauses.append("reference=?")
        params.append(reference)
    if report_ref:
        clauses.append("report_ref=?")
        params.append(report_ref)
    if state:
        clauses.append("state=?")
        params.append(state)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                f"SELECT * FROM deliveries{where} ORDER BY id DESC LIMIT 100", params
            )
        ]


@router.get("/jobs/trace/{reference}")
def trace(reference: str):
    """按业务编号回放一条消息的完整办理轨迹与撤回回执。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        events = [
            dict(event=item["event"], at=item["at"], detail=item["detail"])
            for item in conn.execute(
                "SELECT event, at, detail FROM delivery_events WHERE delivery_id=? ORDER BY id",
                (row["id"],),
            )
        ]
        receipt = conn.execute(
            "SELECT * FROM recall_receipts WHERE reference=?", (reference,)
        ).fetchone()
        return dict(
            delivery=public(row),
            events=events,
            recall_receipt=dict(receipt) if receipt else None,
        )


@router.post("/receive")
def receive(item: QueueReceive):
    """排队收件答复：只表示消息进入接收方队列，尚未实际交付节点承办。"""
    with database() as conn:
        if item.reference:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
            ).fetchone()
            if row is None:
                raise HTTPException(404, "投递不存在")
            if state_of(row) == STATE_RECALLED:
                raise HTTPException(409, detail=recall_block(row))
            if state_of(row) == STATE_DONE:
                raise HTTPException(409, "消息已签收，无需再收件")
        else:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE state=? ORDER BY id LIMIT 1",
                (STATE_PENDING,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可收件的投递")
        if row["received_at"] is None:
            conn.execute(
                "UPDATE deliveries SET received_by=?, received_at=? WHERE id=?",
                (item.worker, time.time(), row["id"]),
            )
            record_event(conn, row["id"], "收件答复", f"接收方 {item.worker} 排队收件")
        token = f"RCV-{row['id']}-{uuid4().hex}"
        return dict(
            receive_token=token,
            id=row["id"],
            reference=row["reference"],
            state=state_of(row),
            worker=item.worker,
        )


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        target_id: int | None = None
        if item.receive_token:
            parts = item.receive_token.split("-", 2)
            if len(parts) != 3 or parts[0] != "RCV" or not parts[1].isdigit():
                raise HTTPException(409, "收件答复无效，重新收件后领取")
            target_id = int(parts[1])

        if target_id is not None:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (target_id,)
            ).fetchone()
            if row is None:
                raise HTTPException(404, "投递不存在")
            state = state_of(row)
            if state == STATE_RECALLED:
                # 领取端必须按撤回回执阻止旧消息继续被新节点承办。
                raise HTTPException(409, detail=recall_block(row))
            if state == STATE_DONE:
                raise HTTPException(409, "消息已签收，无需重复领取")
            if state == STATE_DELIVERED and (row["expires"] or 0) > time.time():
                raise HTTPException(
                    409,
                    f"消息已实际交付节点 {row['worker']}，新节点不得重复承办",
                )
            # 已实际送达且租约到期的消息：不退回待领池，只允许凭原收件答复
            # 就地续约，状态保持「已领取」。
        else:
            # 撤回态与已交付态都不会再进入待领池。
            row = conn.execute(
                "SELECT * FROM deliveries WHERE state=? ORDER BY id LIMIT 1",
                (STATE_PENDING,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")

        token = uuid4().hex
        first_delivery = row["delivered_at"] is None
        conn.execute(
            """
            UPDATE deliveries
               SET worker=?, token=?, expires=?, state=?,
                   delivered_at=COALESCE(delivered_at, ?)
             WHERE id=?
            """,
            (item.worker, token, now + LEASE_SECONDS, STATE_DELIVERED, now, row["id"]),
        )
        if first_delivery:
            record_event(
                conn, row["id"], "实际送达", f"交付节点 {item.worker}，租约 {LEASE_SECONDS}s"
            )
        return dict(
            id=row["id"],
            reference=row["reference"],
            token=token,
            expires=now + LEASE_SECONDS,
            state=STATE_DELIVERED,
            delivered_at=row["delivered_at"] or now,
        )


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        state = state_of(row)
        if state == STATE_RECALLED:
            raise HTTPException(409, detail=recall_block(row))
        if row["token"] != receipt.token:
            raise HTTPException(409, "回执与当前租约不符，重新领取后确认")
        if state == STATE_DONE:
            # 签收重放：已确认送达的结果保持幂等，不退回待领。
            return dict(id=job_id, state=STATE_DONE)
        if row["expires"] <= time.time():
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE deliveries SET done=1, state=? WHERE id=?", (STATE_DONE, job_id)
        )
        record_event(conn, job_id, "签收", f"承办节点 {row['worker']} 确认签收")
        return dict(id=job_id, state=STATE_DONE)


@router.post("/recall")
def recall_delivery(req: RecallRequest):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (req.reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        state = state_of(row)

        if state == STATE_RECALLED:
            # 重发撤回：查回原办理结果与原回执，不重复生成。
            return receipt_body(conn, row, replayed=True)
        if state == STATE_DONE:
            raise HTTPException(409, "消息已签收确认，不能撤回")
        if state == STATE_DELIVERED:
            # 已经明确交付给节点的消息保留最后一次签收，不允许撤回。
            raise HTTPException(
                409,
                detail={
                    "message": "消息已实际交付节点，保留最后一次签收，不能撤回",
                    "reference": row["reference"],
                    "state": STATE_DELIVERED,
                    "worker": row["worker"],
                    "delivered_at": row["delivered_at"],
                },
            )

        now = time.time()
        receipt_no = f"RC-{uuid4().hex[:16].upper()}"
        conn.execute(
            """
            UPDATE deliveries
               SET state=?, recalled_at=?, recall_reason=?, recall_receipt=?,
                   worker=NULL, token=NULL, expires=NULL, replaced_by=COALESCE(replaced_by, ?)
             WHERE id=?
            """,
            (STATE_RECALLED, now, req.reason, receipt_no, req.replacement, row["id"]),
        )
        conn.execute(
            """
            INSERT INTO recall_receipts
                (receipt, reference, delivery_id, report_ref, supersedes, replaced_by, reason, recalled_at)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (
                receipt_no,
                row["reference"],
                row["id"],
                row["report_ref"],
                row["supersedes"],
                req.replacement or row["replaced_by"],
                req.reason,
                now,
            ),
        )
        record_event(conn, row["id"], "撤回请求", req.reason or "发送人撤回待领消息")
        record_event(conn, row["id"], "撤回回执", receipt_no)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (row["id"],)).fetchone()
        return receipt_body(conn, row, replayed=False)


@router.get("/recall-receipts/{reference}")
def recall_receipt(reference: str):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM recall_receipts WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "该业务编号没有撤回回执")
        return dict(row)


@router.get("/workbench")
def workbench(report_ref: str | None = None):
    """整改工作台：按整改报告编号关联原消息与受理接口实际交付的业务编号。

    同一报告下的每个业务编号独立成行，旧通知是否送达、哪份新通知实际送达
    分别可核实，不会因为共用一个报告编号而混在一起。
    """
    with database() as conn:
        if report_ref:
            rows = conn.execute(
                "SELECT * FROM deliveries WHERE report_ref=? ORDER BY id", (report_ref,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM deliveries WHERE report_ref IS NOT NULL ORDER BY id"
            ).fetchall()

        groups: dict[str, dict] = {}
        order: list[str] = []
        for row in rows:
            key = row["report_ref"]
            if key not in groups:
                groups[key] = {"report_ref": key, "items": []}
                order.append(key)
            item = public(row)
            item["received"] = bool(row["received_at"])
            groups[key]["items"].append(item)

        result = []
        for key in order:
            items = groups[key]["items"]
            # 用 replaced_by 串出 原消息 → 更正版 的办理链。
            by_ref = {item["reference"]: item for item in items}
            chain, seen = [], set()
            for item in items:
                if not item["supersedes"] or item["supersedes"] not in by_ref:
                    ref = item["reference"]
                    while ref and ref not in seen:
                        seen.add(ref)
                        chain.append(ref)
                        ref = by_ref.get(ref, {}).get("replaced_by")
            result.append(
                dict(
                    report_ref=key,
                    items=items,
                    chain=chain,
                    delivered_references=[
                        item["reference"] for item in items if item["delivered"]
                    ],
                    recalled_references=[
                        item["reference"] for item in items if item["recalled"]
                    ],
                )
            )
        return result
