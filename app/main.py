import asyncio
import json
import logging
import math
import os
import re
import secrets
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from html import escape
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit

from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.responses import RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, ValidationError

DATA_DIR = Path(os.getenv("DATA_DIR", "/mount/database"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "lava_payments.db"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(DATA_DIR / f"log_{time.strftime('%Y%m%d')}.log"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("lava_webhook")
app = FastAPI(title="Lava.top Webhook Service")
security = HTTPBasic()
USERNAME = os.getenv("WEBHOOK_USERNAME")
PASSWORD = os.getenv("WEBHOOK_PASSWORD")
PAID_EVENTS = {"payment.success", "subscription.recurring.payment.success"}
ENDING_EVENTS = {"subscription.cancelled", "subscription.recurring.payment.failed"}
KNOWN_EVENTS = PAID_EVENTS | ENDING_EVENTS | {"payment.failed"}
ABANDONED_CHECKOUT = "payment window is opened but not completed"
APPLIED = 1
NEEDS_DETAILS = 2
AMBIGUOUS_HISTORY = 3


class Product(BaseModel):
    id: str
    title: str


class Buyer(BaseModel):
    email: str


class WebhookPayload(BaseModel):
    eventType: str
    product: Product
    buyer: Buyer
    contractId: str
    parentContractId: Optional[str] = None
    amount: Optional[float] = None
    currency: Optional[str] = None
    timestamp: Optional[str] = None
    status: Optional[str] = None
    errorMessage: Optional[str] = ""
    cancelledAt: Optional[str] = None
    willExpireAt: Optional[str] = None


class ShortenLinkRequest(BaseModel):
    original_url: str


def parse_datetime(value):
    if not value:
        return None
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if date.tzinfo is None:
        return date.replace(tzinfo=timezone.utc)
    return date.astimezone(timezone.utc)


def connect_db():
    conn = sqlite3.connect(DB_PATH, timeout=3)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with closing(connect_db()) as conn, conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS payments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                product_id TEXT NOT NULL,
                product_title TEXT NOT NULL,
                buyer_email TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                parent_contract_id TEXT,
                amount REAL NOT NULL,
                currency TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT,
                raw_data TEXT NOT NULL,
                received_at TEXT NOT NULL,
                processed INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS channel_members (
                user_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                joined_at TEXT NOT NULL,
                expires_at TEXT,
                subscription_end_date TEXT,
                last_payment_id INTEGER,
                FOREIGN KEY (last_payment_id) REFERENCES payments(id)
            );
            CREATE TABLE IF NOT EXISTS subscription_reminders (
                user_id TEXT PRIMARY KEY,
                last_reminder_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shortened_links (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                short_code TEXT UNIQUE NOT NULL,
                original_url TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS payments_event_contract
                ON payments(event_type, contract_id);
            CREATE TABLE IF NOT EXISTS telegram_delivery_queue (
                payment_id INTEGER NOT NULL,
                user_id TEXT,
                action TEXT NOT NULL,
                message TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (payment_id, action),
                FOREIGN KEY (payment_id) REFERENCES payments(id)
            );
        """)


def verify_credentials(credentials: HTTPBasicCredentials = Depends(security)):
    if not USERNAME or not PASSWORD:
        raise HTTPException(status_code=503, detail="Сервис не настроен")
    correct_username = secrets.compare_digest(credentials.username.encode(), USERNAME.encode())
    correct_password = secrets.compare_digest(credentials.password.encode(), PASSWORD.encode())
    if not (correct_username and correct_password):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверные учетные данные",
            headers={"WWW-Authenticate": "Basic"},
        )
    return credentials.username


def provider_event_time(payload):
    if payload.eventType == "subscription.cancelled":
        return parse_datetime(payload.cancelledAt) or parse_datetime(payload.timestamp)
    return parse_datetime(payload.timestamp)


def insert_payment(conn, payload, raw_data, received_at):
    payment_time = provider_event_time(payload) or received_at
    return conn.execute("""
        INSERT INTO payments (
            event_type, product_id, product_title, buyer_email, contract_id,
            parent_contract_id, amount, currency, timestamp, status,
            error_message, raw_data, received_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        payload.eventType, payload.product.id, payload.product.title, payload.buyer.email,
        payload.contractId, payload.parentContractId, payload.amount or 0,
        payload.currency or "", payment_time.isoformat(),
        payload.status or (
            "success" if payload.eventType in PAID_EVENTS else
            "cancelled" if payload.eventType == "subscription.cancelled" else "failed"
        ),
        payload.errorMessage, raw_data, received_at.isoformat(),
    )).lastrowid


def payment_user_id(payload, data, contract_ids, bot_module):
    mapped_user = bot_module.payment_identity(contract_ids)
    if mapped_user is not None:
        return str(mapped_user)

    legacy_user = re.fullmatch(r"([1-9][0-9]{0,15})@t\.me", payload.buyer.email, re.IGNORECASE)
    if legacy_user is None:
        return None

    with closing(connect_db()) as conn:
        history = conn.execute("""
            SELECT 1
            FROM payments
            WHERE product_id = ? AND buyer_email = ? COLLATE NOCASE
              AND event_type IN ('payment.success', 'subscription.recurring.payment.success')
              AND processed IN (0, 1)
              AND (contract_id IN (?, ?) OR parent_contract_id IN (?, ?))
            LIMIT 1
        """, (payload.product.id, payload.buyer.email, *contract_ids, *contract_ids)).fetchone()
    if history:
        return legacy_user[1]

    product = data["product"]
    offer_id = data.get("offerId") or product.get("offerId") or payload.product.id
    if offer_id == bot_module.LAVA_OFFER_ID:
        return legacy_user[1]
    configured_product = os.getenv("LAVA_PRODUCT_ID")
    if configured_product and payload.product.id == configured_product:
        return legacy_user[1]
    return None


def enqueue_delivery(conn, payment_id, user_id, action, message):
    conn.execute("""
        INSERT INTO telegram_delivery_queue (payment_id, user_id, action, message)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(payment_id, action) DO UPDATE SET
            user_id = excluded.user_id, message = excluded.message,
            attempts = 0, next_attempt_at = 0
    """, (payment_id, user_id, action, message))


def apply_paid_event(conn, payload, payment_id, user_id, member, received_at, paid_at, days):
    event_type = payload.eventType
    current_end = parse_datetime(member["subscription_end_date"]) if member else None
    end_date = max(received_at, current_end or received_at) + timedelta(days=days)
    current_root = (member["parent_contract_id"] or member["contract_id"]) if member else None
    paid_root = payload.parentContractId or payload.contractId
    latest_paid_at = parse_datetime(member["payment_timestamp"]) if member else None
    different_root = bool(current_root and current_root != paid_root)
    stale_payment = bool(
        latest_paid_at and (
            paid_at < latest_paid_at or (different_root and paid_at == latest_paid_at)
        )
    )
    delayed_renewal = bool(
        event_type == "subscription.recurring.payment.success"
        and member and current_end and current_end > received_at
        and member["status"] != "removed" and different_root
    )
    if stale_payment or delayed_renewal:
        new_status, current_payment_id = member["status"], member["last_payment_id"]
    else:
        prior_cancellations = conn.execute("""
            SELECT timestamp, received_at FROM payments
            WHERE event_type = 'subscription.cancelled' AND processed IN (0, 1)
              AND (contract_id = ? OR parent_contract_id = ?)
              AND buyer_email = ? COLLATE NOCASE
        """, (paid_root, paid_root, payload.buyer.email))
        cancellation_times = (
            parse_datetime(row["timestamp"]) or parse_datetime(row["received_at"])
            for row in prior_cancellations
        )
        cancelled = any(date is not None and date >= paid_at for date in cancellation_times)
        new_status = "cancelled" if cancelled else "active"
        current_payment_id = payment_id

    conn.execute("""
        INSERT INTO channel_members
            (user_id, status, joined_at, subscription_end_date, last_payment_id)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            status = excluded.status,
            subscription_end_date = excluded.subscription_end_date,
            last_payment_id = excluded.last_payment_id
    """, (user_id, new_status, received_at.isoformat(), end_date.isoformat(), current_payment_id))
    conn.execute("DELETE FROM subscription_reminders WHERE user_id = ?", (user_id,))

    needs_invite = (
        event_type == "payment.success" or not member or member["status"] == "removed"
        or not current_end or current_end <= received_at
    )
    if needs_invite and new_status != "removed":
        enqueue_delivery(conn, payment_id, user_id, "invite", "")
    else:
        enqueue_delivery(
            conn, payment_id, user_id, "message",
            "✅ Платёж подтверждён. Текущий статус подписки можно посмотреть по /status.",
        )
    admin_message = (
        f"✅ Платёж подтверждён. Пользователь: {escape(user_id)}. "
        f"Сумма: {payload.amount:g} {escape(payload.currency)}. "
        f"Срок при обработке платежа: {end_date:%d.%m.%Y}."
    )
    if new_status == "removed":
        admin_message += " Статус доступа при обработке платежа требовал проверки."
    enqueue_delivery(conn, payment_id, None, "admin", admin_message)


def apply_ending_event(conn, payload, payment_id, user_id, member, event_at):
    if not member or member["status"] not in ("active", "cancelled"):
        return
    incoming_contracts = {value for value in (payload.contractId, payload.parentContractId) if value}
    latest_contracts = {value for value in (member["contract_id"], member["parent_contract_id"]) if value}
    if not incoming_contracts.intersection(latest_contracts):
        return

    cancelled = payload.eventType == "subscription.cancelled"
    latest_time = parse_datetime(member["payment_timestamp"])
    if latest_time and event_at < latest_time:
        return

    current_end = parse_datetime(member["subscription_end_date"])
    provider_end = parse_datetime(payload.willExpireAt) if cancelled else None
    if provider_end and (current_end is None or provider_end > current_end):
        end_value = provider_end.isoformat()
    else:
        end_value = member["subscription_end_date"]
    conn.execute("""
        UPDATE channel_members SET status = 'cancelled', subscription_end_date = ?
        WHERE user_id = ?
    """, (end_value, user_id))
    if member["status"] == "active":
        message = (
            f"ℹ️ Lava сообщила об отмене автопродления {event_at:%d.%m.%Y}." if cancelled
            else f"Платёж за автопродление от {event_at:%d.%m.%Y} не прошёл."
        )
        message += " Текущий статус подписки можно посмотреть по /status."
        enqueue_delivery(conn, payment_id, user_id, "message", message)
        enqueue_delivery(
            conn, payment_id, None, "admin",
            f"🔔 Событие об остановке автопродления от {event_at:%d.%m.%Y}. "
            f"Пользователь: {escape(user_id)}.",
        )


def queue_payment_review(conn, payment_id, reason, review_state):
    enqueue_delivery(
        conn, payment_id, None, "review",
        f"⚠️ Платёжное событие #{payment_id} требует проверки: {reason}.",
    )
    conn.execute("UPDATE payments SET processed = ? WHERE id = ?", (review_state, payment_id))


def persist_payment_event(payload, raw_data, data, received_at):
    import bot as bot_module

    event_type = payload.eventType
    product = data["product"]
    explicit_offer = data.get("offerId") or product.get("offerId")
    if explicit_offer and explicit_offer != bot_module.LAVA_OFFER_ID:
        return "ignored"
    contract_ids = (
        (payload.parentContractId, payload.contractId)
        if event_type != "payment.success"
        else (payload.contractId, payload.parentContractId)
    )
    user_id = payment_user_id(payload, data, contract_ids, bot_module)
    periodicity = None
    days = None
    if user_id and event_type in PAID_EVENTS:
        periodicity, _ = bot_module.resolve_periodicity(
            user_id, payload.amount, payload.currency, contract_ids,
            recurring=event_type == "subscription.recurring.payment.success",
        )
        days = bot_module.PERIOD_DAYS.get(periodicity)

    with closing(connect_db()) as conn, conn:
        # Deduplicate and update access under one write transaction. Old rows remain readable.
        conn.execute("BEGIN IMMEDIATE")
        previous = conn.execute("""
            SELECT id, processed, timestamp, received_at FROM payments
            WHERE event_type = ? AND contract_id = ? ORDER BY id DESC LIMIT 1
        """, (event_type, payload.contractId)).fetchone()
        if previous and previous["processed"] == APPLIED:
            return "duplicate"
        if previous and previous["processed"] == AMBIGUOUS_HISTORY:
            return "manual_review"
        member = conn.execute("""
            SELECT m.*, p.contract_id, p.parent_contract_id, p.timestamp AS payment_timestamp
            FROM channel_members AS m LEFT JOIN payments AS p ON m.last_payment_id = p.id
            WHERE m.user_id = ?
        """, (user_id,)).fetchone()
        if previous and previous["processed"] == 0:
            last_payment_id = (member["last_payment_id"] or 0) if member else 0
            if event_type not in PAID_EVENTS or last_payment_id == previous["id"]:
                return "duplicate"
            if last_payment_id > previous["id"]:
                queue_payment_review(
                    conn, previous["id"], "прошлое начисление не подтверждено", AMBIGUOUS_HISTORY,
                )
                return "manual_review"

        event_at = provider_event_time(payload) or received_at
        if previous:
            payment_id = previous["id"]
            received_at = parse_datetime(previous["received_at"]) or received_at
            event_at = parse_datetime(previous["timestamp"]) or event_at
        else:
            payment_id = insert_payment(conn, payload, raw_data, received_at)

        if user_id is None or (event_type in PAID_EVENTS and days is None):
            if not previous or previous["processed"] != NEEDS_DETAILS:
                reason = "не удалось сопоставить договор" if user_id is None else "период не подтверждён"
                queue_payment_review(conn, payment_id, reason, NEEDS_DETAILS)
            return "manual_review"

        if previous and previous["processed"] == NEEDS_DETAILS:
            conn.execute(
                "DELETE FROM telegram_delivery_queue WHERE payment_id = ? AND action = 'review'",
                (payment_id,),
            )
        if event_type in PAID_EVENTS:
            bot_module.remember_confirmed_periodicity(user_id, periodicity, contract_ids, conn=conn)
            apply_paid_event(conn, payload, payment_id, user_id, member, received_at, event_at, days)
        elif event_type in ENDING_EVENTS:
            apply_ending_event(conn, payload, payment_id, user_id, member, event_at)
        else:
            enqueue_delivery(
                conn, payment_id, user_id, "message",
                f"Платёж от {event_at:%d.%m.%Y} не прошёл. Текущий статус можно посмотреть по /status.",
            )
            enqueue_delivery(
                conn, payment_id, None, "admin",
                f"❌ Платёж от {event_at:%d.%m.%Y} не прошёл. Пользователь: {escape(user_id)}.",
            )
        conn.execute("UPDATE payments SET processed = ? WHERE id = ?", (APPLIED, payment_id))
    return "success"


def deliver_pending_notifications():
    import bot as bot_module

    now = time.time()
    with closing(connect_db()) as conn:
        pending = conn.execute("""
            SELECT * FROM telegram_delivery_queue WHERE next_attempt_at <= ?
            ORDER BY attempts, payment_id LIMIT 10
        """, (now,)).fetchall()

    for item in pending:
        delivered = False
        try:
            if item["action"] in ("admin", "review"):
                delivered = bool(bot_module.notify_admin(item["message"]))
            elif item["action"] == "invite":
                with closing(connect_db()) as conn:
                    member = conn.execute("""
                        SELECT status, subscription_end_date FROM channel_members WHERE user_id = ?
                    """, (item["user_id"],)).fetchone()
                end_date = parse_datetime(member["subscription_end_date"]) if member else None
                entitled = (
                    member and member["status"] in ("active", "cancelled")
                    and end_date and end_date > datetime.now(timezone.utc)
                )
                delivered = not entitled or bot_module.add_user_to_channel(item["user_id"])
            else:
                bot_module.bot.send_message(item["user_id"], item["message"])
                delivered = True
        except Exception:
            logger.warning("Не удалось доставить уведомление Telegram")

        with closing(connect_db()) as conn, conn:
            if delivered:
                conn.execute("DELETE FROM telegram_delivery_queue WHERE payment_id = ? AND action = ?",
                             (item["payment_id"], item["action"]))
            else:
                delay = min(3600, 30 * (2 ** min(item["attempts"], 7)))
                conn.execute("""
                    UPDATE telegram_delivery_queue SET attempts = attempts + 1, next_attempt_at = ?
                    WHERE payment_id = ? AND action = ?
                """, (time.time() + delay, item["payment_id"], item["action"]))


async def deliver_notifications_periodically():
    while True:
        try:
            await asyncio.to_thread(deliver_pending_notifications)
        except Exception:
            logger.warning("Очередь уведомлений Telegram временно недоступна")
        await asyncio.sleep(5)


def cleanup_old_shortened_links(days_to_keep=7, force=False):
    try:
        with closing(connect_db()) as conn, conn:
            count = conn.execute("SELECT COUNT(*) FROM shortened_links").fetchone()[0]
            if count <= 1000 and not force:
                return 0
            cutoff = (datetime.now() - timedelta(days=days_to_keep)).isoformat()
            return conn.execute("DELETE FROM shortened_links WHERE created_at < ?", (cutoff,)).rowcount
    except sqlite3.Error:
        logger.warning("Не удалось очистить устаревшие короткие ссылки")
        return 0


async def periodic_cleanup_task():
    while True:
        try:
            with closing(connect_db()) as conn:
                count = conn.execute("SELECT COUNT(*) FROM shortened_links").fetchone()[0]
            if count > 5000:
                cleanup_old_shortened_links(days_to_keep=3)
                interval = 10800
            elif count > 1000:
                cleanup_old_shortened_links(days_to_keep=5)
                interval = 43200
            else:
                interval = 86400
        except sqlite3.Error:
            logger.warning("Не удалось проверить количество коротких ссылок")
            interval = 3600
        await asyncio.sleep(interval)


@app.on_event("startup")
async def startup_event():
    init_db()
    cleanup_old_shortened_links(days_to_keep=30, force=True)
    app.state.background_tasks = (
        asyncio.create_task(periodic_cleanup_task()),
        asyncio.create_task(deliver_notifications_periodically()),
    )


@app.on_event("shutdown")
async def shutdown_event():
    tasks = getattr(app.state, "background_tasks", ())
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/")
def root(_: str = Depends(verify_credentials)):
    return {"status": "ok", "message": "Lava.top webhook service is running"}


@app.post("/lava/payment")
async def lava_webhook(request: Request, _: str = Depends(verify_credentials)):
    try:
        raw_data = (await request.body()).decode("utf-8")
        data = json.loads(raw_data)
        if not isinstance(data, dict):
            raise ValueError
        event_type = data.get("eventType") or data.get("event_type")
        if not isinstance(event_type, str) or not event_type:
            raise ValueError
        if event_type not in KNOWN_EVENTS:
            return {"status": "ignored"}
        payload = WebhookPayload.model_validate(data)
        if not payload.contractId.strip():
            raise ValueError
        if event_type in PAID_EVENTS and (
            payload.amount is None or not math.isfinite(payload.amount)
            or payload.amount < 0 or not payload.currency
        ):
            raise ValueError
    except (UnicodeError, ValueError, ValidationError):
        raise HTTPException(status_code=400, detail="Некорректное платёжное событие") from None

    # Lava reports an abandoned checkout as a failed payment. There is no charge
    # or subscription change to apply, even if an invoice is linked to a user.
    if event_type == "payment.failed" and (payload.errorMessage or "").strip().casefold() == ABANDONED_CHECKOUT:
        return {"status": "ignored"}

    received_at = datetime.now(timezone.utc)
    for attempt in range(2):
        try:
            result = await asyncio.to_thread(persist_payment_event, payload, raw_data, data, received_at)
            return {"status": result}
        except Exception as exc:
            sqlite_code = getattr(exc, "sqlite_errorcode", None)
            if attempt == 0 and sqlite_code is not None and (sqlite_code & 0xFF) in (
                sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED,
            ):
                await asyncio.sleep(0.1)
                continue
            logger.error("Не удалось сохранить платёжное событие (%s, SQLite: %s)",
                         type(exc).__name__, getattr(exc, "sqlite_errorname", None))
            raise HTTPException(status_code=503, detail="Не удалось сохранить событие") from None


@app.post("/shorten")
def shorten_url(request: ShortenLinkRequest, _: str = Depends(verify_credentials)):
    try:
        parsed = urlsplit(request.original_url)
        valid_url = parsed.scheme == "https" and bool(parsed.hostname)
    except ValueError:
        valid_url = False
    if not valid_url:
        raise HTTPException(status_code=400, detail="Нужна корректная HTTPS-ссылка")

    short_code = secrets.token_urlsafe(9)
    try:
        with closing(connect_db()) as conn, conn:
            conn.execute("""
                INSERT INTO shortened_links (short_code, original_url, created_at) VALUES (?, ?, ?)
            """, (short_code, request.original_url, datetime.now().isoformat()))
    except sqlite3.Error:
        logger.error("Не удалось сохранить короткую ссылку")
        raise HTTPException(status_code=503, detail="Не удалось сохранить ссылку") from None
    return {"short_code": short_code}


@app.get("/payment/{short_code}")
def redirect_to_original(short_code: str):
    try:
        with closing(connect_db()) as conn:
            row = conn.execute(
                "SELECT original_url FROM shortened_links WHERE short_code = ?", (short_code,),
            ).fetchone()
    except sqlite3.Error:
        logger.error("Не удалось прочитать короткую ссылку")
        raise HTTPException(status_code=503, detail="Не удалось прочитать ссылку") from None
    if row is None:
        raise HTTPException(status_code=404, detail="Ссылка не найдена")
    return RedirectResponse(url=row["original_url"])
