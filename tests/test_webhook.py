"""Regression tests for the Buryatfilms payment flow with fake Lava and Telegram calls."""
import logging
import os
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))


class PaymentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        data = tempfile.TemporaryDirectory()
        cls.addClassCleanup(data.cleanup)
        settings = patch.dict(os.environ, {
            "DATA_DIR": data.name,
            "BOT_TOKEN": "123456:local-test-token",
            "LAVA_API_KEY": "local-test-key",
            "LAVA_OFFER_ID": "offer-test",
            "LAVA_PRODUCT_ID": "product-test",
            "CHANNEL_ID": "-100500",
            "ADMIN_ID": "3300",
            "WEBHOOK_USERNAME": "lava-test",
            "WEBHOOK_PASSWORD": "test-password",
        })
        settings.start()
        cls.addClassCleanup(settings.stop)

        root_logger = logging.getLogger()
        existing_handlers = list(root_logger.handlers)

        def restore_logging():
            for handler in tuple(root_logger.handlers):
                if handler not in existing_handlers:
                    root_logger.removeHandler(handler)
                    handler.close()

        cls.addClassCleanup(restore_logging)

        import bot
        import main

        cls.bot = bot
        cls.web = main

    def setUp(self):
        self.web.init_db()
        self.bot.ensure_extra_tables()
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn, conn:
            for table in ("payments", "channel_members", "telegram_delivery_queue", "contract_periodicity", "member_invites"):
                conn.execute(f"DELETE FROM {table}")

        self.started = datetime.now(timezone.utc).replace(microsecond=0)
        self.auth = ("lava-test", "test-password")
        self.client = TestClient(self.web.app)
        self.addCleanup(self.client.close)

        for name in ("get", "post"):
            network = patch.object(self.bot.requests, name, side_effect=AssertionError("External requests are disabled"))
            network.start()
            self.addCleanup(network.stop)

    def event(self, kind, contract, parent=None, **fields):
        body = {
            "eventType": kind,
            "product": {"id": "product-test", "title": "Buryatfilms"},
            "buyer": {"email": "4567@t.me"},
            "contractId": contract,
            "parentContractId": parent,
            "amount": 1.0,
            "currency": "USD",
            "timestamp": self.started.isoformat(),
            "status": "success",
        }
        body.update(fields)
        return self.client.post("/lava/payment", json=body, auth=self.auth)

    def register_contract(self, contract, period="MONTHLY", user="4567"):
        self.bot.remember_confirmed_periodicity(user, period, (contract,))

    def membership(self, user="4567"):
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn:
            row = conn.execute(
                "SELECT status, subscription_end_date FROM channel_members WHERE user_id = ?", (user,),
            ).fetchone()
        if row is None:
            return None
        return row[0], datetime.fromisoformat(row[1])

    def payment_count(self, contract):
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn:
            return conn.execute(
                "SELECT count(*) FROM payments WHERE contract_id = ?", (contract,),
            ).fetchone()[0]

    def test_duplicate_initial_payment_keeps_one_payment_and_one_access_period(self):
        self.register_contract("initial-duplicate", "PERIOD_90_DAYS")
        reply = self.event("payment.success", "initial-duplicate")
        self.assertEqual(reply.status_code, 200, reply.text)
        first = self.membership()
        self.assertIsNotNone(first)
        self.assertGreater(first[1] - self.started, timedelta(days=89))
        self.assertLess(first[1] - self.started, timedelta(days=91))

        duplicate = self.event("payment.success", "initial-duplicate")
        self.assertEqual(duplicate.status_code, 200, duplicate.text)
        self.assertEqual(self.payment_count("initial-duplicate"), 1)
        self.assertEqual(self.membership(), first)

    def test_early_renewal_extends_existing_deadline_once(self):
        self.register_contract("initial-renewal")
        reply = self.event("payment.success", "initial-renewal")
        self.assertEqual(reply.status_code, 200, reply.text)
        previous = self.membership()[1]

        for _ in range(2):
            renewal = self.event(
                "subscription.recurring.payment.success",
                "renewal-one", "initial-renewal",
                timestamp=(self.started + timedelta(days=20)).isoformat(),
            )
            self.assertEqual(renewal.status_code, 200, renewal.text)

        self.assertEqual(self.membership()[1] - previous, timedelta(days=30))
        self.assertEqual(self.payment_count("renewal-one"), 1)

    def test_late_cancel_from_old_contract_does_not_touch_current_one(self):
        for n, contract in enumerate(("previous-contract", "current-contract")):
            self.register_contract(contract)
            reply = self.event("payment.success", contract, timestamp=(self.started + timedelta(seconds=n)).isoformat())
            self.assertEqual(reply.status_code, 200, reply.text)
        before = self.membership()

        reply = self.event(
            "subscription.cancelled", "previous-contract",
            cancelledAt=(self.started + timedelta(seconds=2)).isoformat(),
        )
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(self.membership(), before)

    def test_cancel_without_expiration_preserves_paid_deadline(self):
        self.register_contract("cancel-current")
        initial = self.event("payment.success", "cancel-current")
        self.assertEqual(initial.status_code, 200, initial.text)
        before = self.membership()[1]

        reply = self.event("subscription.cancelled", "cancel-current", cancelledAt=self.started.isoformat())
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(self.membership(), ("cancelled", before))

    def test_storage_failure_is_not_acknowledged_as_a_success(self):
        with patch.object(self.web, "persist_payment_event", side_effect=sqlite3.OperationalError("not saved")):
            reply = self.event("payment.success", "storage-down")
        self.assertGreaterEqual(reply.status_code, 500)
        self.assertEqual(self.payment_count("storage-down"), 0)

    def test_abandoned_checkouts_do_not_notify_or_change_access(self):
        self.register_contract("paid-before-abandonment")
        self.assertEqual(self.event("payment.success", "paid-before-abandonment").status_code, 200)
        before = self.membership()
        self.register_contract("known-abandonment")
        for contract in ("known-abandonment", "unmatched-abandonment", "unmatched-abandonment"):
            reply = self.event(
                "payment.failed", contract, status="subscription-failed",
                errorMessage="Payment window is opened but not completed",
            )
            self.assertEqual(reply.json(), {"status": "ignored"})
            self.assertEqual(self.payment_count(contract), 0)
        self.assertEqual(self.membership(), before)

        self.register_contract("declined-payment")
        reply = self.event("payment.failed", "declined-payment", errorMessage="Card declined")
        self.assertEqual(reply.json(), {"status": "success"})
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn:
            actions = conn.execute(
                "SELECT action FROM telegram_delivery_queue WHERE payment_id = "
                "(SELECT id FROM payments WHERE contract_id = ?) ORDER BY action",
                ("declined-payment",),
            ).fetchall()
        self.assertEqual(actions, [("admin",), ("message",)])

    def test_webhook_retries_temporary_sqlite_lock(self):
        error = sqlite3.OperationalError("database is locked")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY
        persist = self.web.persist_payment_event
        self.register_contract("locked-payment")
        def lock_once(*args):
            if mocked.call_count == 1:
                raise error
            return persist(*args)

        with patch.object(self.web, "persist_payment_event", side_effect=lock_once) as mocked:
            reply = self.event("payment.success", "locked-payment")
        self.assertEqual(reply.json(), {"status": "success"})
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(self.payment_count("locked-payment"), 1)

    def test_unknown_events_and_missing_payment_links(self):
        unknown = self.client.post("/lava/payment", json={"eventType": "future.event"}, auth=self.auth)
        self.assertEqual(unknown.status_code, 200, unknown.text)
        self.assertEqual(self.client.get("/payment/nonexistent").status_code, 404)
        self.assertEqual(self.client.post("/admin/reset_db", auth=self.auth).status_code, 404)


    def test_failed_telegram_invitation_is_retried_after_payment_is_saved(self):
        self.register_contract("retry-invitation")
        reply = self.event("payment.success", "retry-invitation")
        self.assertEqual(reply.status_code, 200, reply.text)
        initial_membership = self.membership()
        self.assertIsNotNone(initial_membership)

        with (
            patch.object(self.bot, "add_user_to_channel", side_effect=[False, True]) as invitation,
            patch.object(self.bot, "notify_admin", return_value=True),
        ):
            self.web.deliver_pending_notifications()
            with closing(sqlite3.connect(self.web.DB_PATH)) as conn, conn:
                row = conn.execute(
                    "SELECT attempts FROM telegram_delivery_queue WHERE action = 'invite'"
                ).fetchone()
                self.assertEqual(row, (1,))
                conn.execute("UPDATE telegram_delivery_queue SET next_attempt_at = 0")

            self.web.deliver_pending_notifications()
            self.assertEqual(invitation.call_count, 2)

        self.assertEqual(self.membership(), initial_membership)
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM telegram_delivery_queue").fetchone()[0], 0)

    def test_health_endpoint_exposes_no_payment_data(self):
        reply = self.client.get("/healthz")
        self.assertEqual(reply.status_code, 200)
        self.assertEqual(reply.json(), {"status": "ok"})

    def test_invitation_approves_only_the_subscriber(self):
        self.register_contract("private-invitation")
        reply = self.event("payment.success", "private-invitation")
        self.assertEqual(reply.status_code, 200, reply.text)
        link = "https://t.me/+fake-link"

        def request(user):
            return SimpleNamespace(
                chat=SimpleNamespace(id=-100500),
                from_user=SimpleNamespace(id=user),
                invite_link=SimpleNamespace(invite_link=link),
            )

        with (
            patch.object(self.bot.bot, "create_chat_invite_link", return_value=SimpleNamespace(invite_link=link)) as make,
            patch.object(self.bot.bot, "send_message"),
            patch.object(self.bot.bot, "approve_chat_join_request") as approve,
            patch.object(self.bot.bot, "decline_chat_join_request") as decline,
        ):
            self.assertTrue(self.bot.add_user_to_channel("4567"))
            self.assertTrue(self.bot.add_user_to_channel("4567"))
            self.assertEqual(make.call_count, 1)
            self.assertTrue(make.call_args.kwargs["creates_join_request"])
            self.bot.on_join_request(request(4568))
            self.bot.on_join_request(request(4567))
            decline.assert_called_once_with(-100500, 4568)
            approve.assert_called_once_with(-100500, 4567)

    def test_shortener_failure_keeps_the_checkout_url(self):
        checkout = "https://app.lava.top/test-invoice"
        with patch.object(
            self.bot.requests, "post", side_effect=self.bot.requests.exceptions.Timeout,
        ):
            self.assertEqual(self.bot.shorten_payment_url(checkout), checkout)

    def test_delayed_first_payment_preserves_the_newer_contract(self):
        self.register_contract("newer-first")
        self.register_contract("older-first")
        first = self.event("payment.success", "newer-first")
        self.assertEqual(first.status_code, 200, first.text)

        delayed = self.event(
            "payment.success", "older-first",
            timestamp=(self.started - timedelta(days=1)).isoformat(),
        )
        self.assertEqual(delayed.status_code, 200, delayed.text)
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn:
            current = conn.execute(
                """SELECT p.contract_id FROM channel_members AS m
                   JOIN payments AS p ON p.id = m.last_payment_id WHERE m.user_id = ?""",
                ("4567",),
            ).fetchone()
        self.assertEqual(current, ("newer-first",))

    def test_payment_rolls_back_if_contract_period_cannot_be_saved(self):
        self.register_contract("atomic-payment")
        with patch.object(self.bot, "remember_confirmed_periodicity", side_effect=sqlite3.OperationalError):
            failed = self.event("payment.success", "atomic-payment")
        self.assertGreaterEqual(failed.status_code, 500)
        self.assertIsNone(self.membership())
        self.assertEqual(self.payment_count("atomic-payment"), 0)

        retried = self.event("payment.success", "atomic-payment")
        self.assertEqual(retried.status_code, 200, retried.text)
        self.assertEqual(self.payment_count("atomic-payment"), 1)
        self.assertIsNotNone(self.membership())

    def test_expiration_does_not_change_membership_when_telegram_is_unreachable(self):
        self.register_contract("membership-lookup-failure")
        first = self.event("payment.success", "membership-lookup-failure")
        self.assertEqual(first.status_code, 200, first.text)

        old_expiration = self.started - timedelta(days=40)
        with closing(sqlite3.connect(self.web.DB_PATH)) as conn, conn:
            conn.execute(
                "UPDATE channel_members SET subscription_end_date = ? WHERE user_id = ?",
                (old_expiration.isoformat(), "4567"),
            )
        before = self.membership()
        with patch.object(self.bot.bot, "get_chat_member", side_effect=self.bot.requests.exceptions.Timeout):
            self.bot.check_subscription_expiration()
        self.assertEqual(self.membership(), before)

    def test_new_invoice_records_owner_and_the_selected_period(self):
        response = SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"id": "new-invoice", "paymentUrl": "https://app.lava.top/test-invoice"},
        )
        with patch.object(self.bot.requests, "post", return_value=response) as post:
            invoice = self.bot.create_payment_link("4567", "offer-test", "PERIOD_YEAR", "USD")
        self.assertEqual(invoice["id"], "new-invoice")
        self.assertIn("timeout", post.call_args.kwargs)
        self.assertEqual(self.bot.payment_identity(("new-invoice",)), "4567")
        self.assertEqual(
            self.bot.resolve_periodicity("4567", 1.0, "USD", ("new-invoice",)),
            ("PERIOD_YEAR", "contract"),
        )

if __name__ == "__main__":
    unittest.main()
