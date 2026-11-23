import os
import logging
import sqlite3
import requests
import telebot
from telebot import types, apihelper
import threading
import time
from pathlib import Path
from datetime import datetime, timedelta, timezone
from contextlib import closing
from html import escape
from urllib.parse import urlsplit

# Настройка логирования
DATA_DIR = Path(os.getenv("DATA_DIR", "/mount/database"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

log_file = DATA_DIR / f"log_{time.strftime('%Y%m%d')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("payment_bot")
# Получение настроек из переменных окружения
BOT_TOKEN = os.getenv("BOT_TOKEN")
LAVA_API_KEY = os.getenv("LAVA_API_KEY")
LAVA_OFFER_ID = os.getenv("LAVA_OFFER_ID", "4e5762c9-3201-4bc3-90b3-7de2c9ef324f")
CHANNEL_ID = os.getenv("CHANNEL_ID")
ADMIN_ID = os.getenv("ADMIN_ID")
DB_PATH = DATA_DIR / "lava_payments.db"
SUPPORT_USERNAME = os.getenv("SUPPORT_USERNAME", "support")  # Имя пользователя техподдержки в Telegram
USERNAME = os.getenv("WEBHOOK_USERNAME")
PASSWORD = os.getenv("WEBHOOK_PASSWORD")
LAVA_TIMEOUT = (3, 8)



# Словарь дней для каждого периода
PERIOD_DAYS = {
    "MONTHLY": 30,
    "PERIOD_90_DAYS": 90,
    "PERIOD_180_DAYS": 180,
    "PERIOD_YEAR": 365
}

def _db():
    return sqlite3.connect(DB_PATH, timeout=5)


def ensure_extra_tables():
    with closing(_db()) as conn, conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS contract_periodicity (
            contract_id TEXT PRIMARY KEY, user_id TEXT NOT NULL,
            periodicity TEXT NOT NULL, created_at TEXT NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS member_invites (
            invite_link TEXT PRIMARY KEY, user_id TEXT NOT NULL, expires_at INTEGER NOT NULL)""")


def remember_confirmed_periodicity(user_id, periodicity, contract_ids=(), *, conn=None):
    if periodicity not in PERIOD_DAYS:
        return
    identifiers = [str(contract_id) for contract_id in contract_ids if contract_id]
    if not identifiers:
        return
    if conn is not None:
        _store_contract_periodicity(conn, str(user_id), periodicity, identifiers)
        return

    ensure_extra_tables()
    with closing(_db()) as connection, connection:
        _store_contract_periodicity(connection, str(user_id), periodicity, identifiers)


def _store_contract_periodicity(conn, subscriber, periodicity, identifiers):
    now = datetime.now(timezone.utc).isoformat()
    for contract_id in identifiers:
        conn.execute(
            """INSERT INTO contract_periodicity (contract_id, user_id, periodicity, created_at)
               VALUES (?, ?, ?, ?) ON CONFLICT(contract_id) DO NOTHING""",
            (contract_id, subscriber, periodicity, now),
        )
        stored = conn.execute(
            "SELECT user_id, periodicity FROM contract_periodicity WHERE contract_id = ?",
            (contract_id,),
        ).fetchone()
        if tuple(stored) != (subscriber, periodicity):
            raise ValueError("Contract is associated with a different subscriber or period")


def _contract_periods(contract_ids):
    identifiers = [str(contract_id) for contract_id in contract_ids if contract_id]
    if not identifiers:
        return set()
    ensure_extra_tables()
    with closing(_db()) as conn:
        rows = set()
        for identifier in identifiers:
            row = conn.execute(
                "SELECT user_id, periodicity FROM contract_periodicity WHERE contract_id = ?",
                (identifier,),
            ).fetchone()
            if row:
                rows.add(row)
    return rows


def payment_identity(contract_ids):
    users = {user_id for user_id, _ in _contract_periods(contract_ids)}
    if len(users) > 1:
        raise ValueError("Payment contracts belong to different subscribers")
    return next(iter(users), None)


def _utc_datetime(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def get_periodicity_by_amount(amount, currency="RUB"):
    try:
        amount = float(amount)
    except (TypeError, ValueError):
        return None
    currency = str(currency or "").upper()
    matches = {
        price["periodicity"]
        for offer in get_available_subscriptions() or []
        for price in offer["prices"]
        if price["periodicity"] in PERIOD_DAYS
        and price["currencies"].get(currency) == amount
    }
    if len(matches) == 1:
        return matches.pop()
    if matches or currency != "RUB":
        return None
    legacy_prices = (
        ("PRICE_MONTHLY", "MONTHLY"), ("PRICE_3_MONTHS", "PERIOD_90_DAYS"),
        ("PRICE_6_MONTHS", "PERIOD_180_DAYS"), ("PRICE_YEARLY", "PERIOD_YEAR"),
    )
    configured = set()
    for name, period in legacy_prices:
        try:
            if float(os.getenv(name, "")) == amount:
                configured.add(period)
        except ValueError:
            continue
    return configured.pop() if len(configured) == 1 else None


def resolve_periodicity(user_id, amount, currency, contract_ids=(), recurring=False):
    rows = _contract_periods(contract_ids)
    if rows:
        (subscriber, period) = next(iter(rows))
        if len(rows) != 1 or subscriber != str(user_id):
            return None, "contract_mismatch"
        return (period, "contract") if period in PERIOD_DAYS else (None, "unknown")

    if recurring:
        identifiers = {str(contract_id) for contract_id in contract_ids if contract_id}
        with closing(_db()) as conn:
            legacy = conn.execute(
                """SELECT COALESCE(NULLIF(p.parent_contract_id, ''), p.contract_id), p.event_type,
                          p.timestamp, p.received_at, cm.subscription_end_date
                   FROM channel_members cm JOIN payments p ON p.id = cm.last_payment_id
                   WHERE cm.user_id = ?""",
                (str(user_id),),
            ).fetchone()
        if legacy and legacy[0] in identifiers and legacy[1] == "payment.success":
            end = _utc_datetime(legacy[4])
            for raw_start in legacy[2:4]:
                start = _utc_datetime(raw_start)
                if start and end:
                    matches = {
                        key for key, days in PERIOD_DAYS.items()
                        if abs((end - start - timedelta(days=days)).total_seconds()) < 300
                    }
                    if len(matches) == 1:
                        return matches.pop(), "historical_contract"

    period = get_periodicity_by_amount(amount, currency)
    return (period, "amount") if period else (None, "unknown")

# В начале файла, где определяются другие константы
default_message = """Добро пожаловать в канал с бурятскими мультфильмами и сериалами.
"""

# Получаем сообщение из переменной окружения или используем значение по умолчанию
MAIN_MESSAGE = os.getenv("MAIN_MESSAGE", default_message).replace('\\n', '\n')

# Обновляем словари для переводов
PERIOD_TRANSLATIONS = {
    "MONTHLY": "1 месяц",
    "PERIOD_90_DAYS": "3 месяца",
    "PERIOD_180_DAYS": "6 месяцев",
    "PERIOD_YEAR": "1 год"
}

CURRENCY_TRANSLATIONS = {
    "RUB": "₽",
    "USD": "$",
    "EUR": "€"
}

# Добавляем константы для настройки уведомлений
GRACE_PERIOD_DAYS = 3  # Дней отсрочки после окончания подписки
NOTIFY_BEFORE_DAYS = [7, 3, 1]  # За сколько дней уведомлять об окончании подписки

# Инициализация бота
bot = telebot.TeleBot(BOT_TOKEN)


# Функция для получения списка доступных подписок
def get_available_subscriptions():
    url = "https://gate.lava.top/api/v2/products"
    params = {
        "contentCategories": "PRODUCT",
        "feedVisibility": "ONLY_VISIBLE",
        "showAllSubscriptionPeriods": "true"
    }
    headers = {
        "X-Api-Key": LAVA_API_KEY
    }
    
    try:
        response = requests.get(url, params=params, headers=headers, timeout=LAVA_TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        subscriptions = []
        for item in data.get("items", []):
            if item.get("type") == "SUBSCRIPTION":
                for offer in item.get("offers", []):
                    # Фильтруем по offer_id
                    if offer.get("id") != LAVA_OFFER_ID:
                        continue
                        
                    # Группируем цены по периодичности
                    prices_by_period = {}
                    for price in offer["prices"]:
                        if price["periodicity"] not in prices_by_period:
                            prices_by_period[price["periodicity"]] = {}
                        prices_by_period[price["periodicity"]][price["currency"]] = price["amount"]
                    
                    # Преобразуем в список для удобства
                    prices = []
                    for periodicity, currencies in prices_by_period.items():
                        prices.append({
                            "periodicity": periodicity,
                            "currencies": currencies
                        })
                    
                    if prices:
                        subscriptions.append({
                            "offer_id": offer["id"],
                            "product_id": item.get("id"),
                            "name": offer["name"],
                            "description": offer["description"],
                            "prices": prices
                        })
        
        return subscriptions
    except Exception as e:
        logger.warning("Не удалось загрузить тарифы Lava: %s", type(e).__name__)
        return None

# Функция для создания ссылки на оплату
def create_payment_link(user_id, offer_id, periodicity, currency="RUB"):
    if offer_id != LAVA_OFFER_ID or periodicity not in PERIOD_DAYS or currency not in CURRENCY_TRANSLATIONS:
        return None
    try:
        response = requests.post(
            "https://gate.lava.top/api/v2/invoice",
            headers={"X-Api-Key": LAVA_API_KEY},
            json={
                "email": f"{user_id}@t.me", "offerId": offer_id,
                "periodicity": periodicity, "currency": currency, "buyerLanguage": "RU",
                "clientUtm": {},
            },
            timeout=LAVA_TIMEOUT,
        )
        response.raise_for_status()
        invoice = response.json()
        contract = invoice.get("id") or invoice.get("contractId") or invoice.get("invoiceId")
        link = invoice.get("paymentUrl")
        if not contract or not isinstance(link, str):
            logger.warning("В ответе Lava отсутствует договор или ссылка")
            return None
        url = urlsplit(link)
        if url.scheme != "https" or not url.hostname:
            logger.warning("В ответе Lava некорректная платёжная ссылка")
            return None
        remember_confirmed_periodicity(user_id, periodicity, (contract,))
        return invoice
    except (requests.RequestException, sqlite3.Error, ValueError, TypeError, AttributeError) as error:
        logger.warning("Не удалось создать счёт Lava: %s", type(error).__name__)
        return None


def cancel_subscription(user_id, contract_id):
    error_text = "❌ Не удалось отключить автопродление. Попробуйте позже или напишите в поддержку."
    subscription = check_subscription_status(user_id)
    if subscription["status"] != "active" or subscription.get("contract_id") != contract_id:
        return False, "Подписка изменилась. Откройте актуальный статус."
    try:
        response = requests.delete(
            "https://gate.lava.top/api/v1/subscriptions",
            headers={"X-Api-Key": LAVA_API_KEY},
            params={"contractId": contract_id, "email": f"{user_id}@t.me"},
            timeout=LAVA_TIMEOUT,
        )
        if response.status_code not in (200, 204):
            logger.warning("Lava не подтвердила отмену: HTTP %s", response.status_code)
            return False, error_text
        with closing(_db()) as conn, conn:
            conn.execute(
                """UPDATE channel_members SET status = 'cancelled'
                   WHERE user_id = ? AND status = 'active'
                     AND last_payment_id IN (
                         SELECT id FROM payments
                         WHERE COALESCE(NULLIF(parent_contract_id, ''), contract_id) = ?)""",
                (str(user_id), contract_id),
            )
        return True, "✅ Автопродление подписки отключено."
    except (requests.RequestException, sqlite3.Error) as error:
        logger.warning("Ошибка при отмене подписки: %s", type(error).__name__)
        return False, error_text

# Функция для проверки статуса подписки пользователя
def check_subscription_status(user_id):
    user_id = str(user_id)
    try:
        with closing(_db()) as conn:
            member = conn.execute(
                """SELECT cm.status, cm.subscription_end_date,
                          COALESCE(NULLIF(p.parent_contract_id, ''), p.contract_id)
                   FROM channel_members cm LEFT JOIN payments p ON p.id = cm.last_payment_id
                   WHERE cm.user_id = ?""",
                (user_id,),
            ).fetchone()
            if member:
                status, end_value, contract_id = member
                end = _utc_datetime(end_value)
                if status in ("active", "cancelled"):
                    if not end:
                        status = "error"
                    elif end <= datetime.now(timezone.utc):
                        status = "inactive"
                return {"status": status, "end_date": end_value, "contract_id": contract_id}

            payment = conn.execute(
                """SELECT timestamp, event_type, contract_id, parent_contract_id, amount, currency
                   FROM payments WHERE buyer_email = ?
                     AND event_type IN ('payment.success', 'subscription.recurring.payment.success')
                   ORDER BY id DESC LIMIT 1""",
                (f"{user_id}@t.me",),
            ).fetchone()
        if not payment:
            return {"status": "no_subscription"}
        stamp, event_type, contract, parent, amount, currency = payment
        start = _utc_datetime(stamp)
        period, _ = resolve_periodicity(
            user_id, amount, currency, (contract, parent),
            recurring=event_type == "subscription.recurring.payment.success",
        )
        if not start or not period:
            return {"status": "error"}
        end = start + timedelta(days=PERIOD_DAYS[period])
        return {
            "status": "active" if end > datetime.now(timezone.utc) else "inactive",
            "end_date": end.isoformat(), "contract_id": parent or contract,
        }
    except (sqlite3.Error, ValueError) as error:
        logger.warning("Не удалось прочитать статус подписки: %s", type(error).__name__)
        return {"status": "error"}


def user_has_access(user_id):
    with closing(_db()) as conn:
        row = conn.execute(
            "SELECT status, subscription_end_date FROM channel_members WHERE user_id = ?",
            (str(user_id),),
        ).fetchone()
    if not row or row[0] not in ("active", "cancelled"):
        return False
    end = _utc_datetime(row[1])
    return bool(end and end > datetime.now(timezone.utc))


def add_user_to_channel(user_id):
    user_id = str(user_id)
    try:
        if not user_has_access(user_id):
            return False
        ensure_extra_tables()
        now = int(time.time())
        with closing(_db()) as conn:
            existing = conn.execute(
                """SELECT invite_link FROM member_invites WHERE user_id = ? AND expires_at > ?
                   ORDER BY expires_at DESC LIMIT 1""",
                (user_id, now),
            ).fetchone()
        if existing:
            link = existing[0]
        else:
            expires_at = now + 86400
            link = bot.create_chat_invite_link(
                chat_id=CHANNEL_ID, creates_join_request=True, expire_date=expires_at,
            ).invite_link
            with closing(_db()) as conn, conn:
                conn.execute("DELETE FROM member_invites WHERE expires_at <= ?", (now,))
                conn.execute(
                    "INSERT INTO member_invites (invite_link, user_id, expires_at) VALUES (?, ?, ?)",
                    (link, user_id, expires_at),
                )
        markup = types.InlineKeyboardMarkup(row_width=1)
        markup.add(types.InlineKeyboardButton("📺 Войти в канал", url=link))
        bot.send_message(
            user_id, "Отправьте заявку по кнопке. Ссылка действует для вашего аккаунта.",
            reply_markup=markup,
        )
        return True
    except (sqlite3.Error, apihelper.ApiException, requests.RequestException) as error:
        logger.warning("Не удалось выдать приглашение: %s", type(error).__name__)
        return False


@bot.chat_join_request_handler(func=lambda request: str(request.chat.id) == str(CHANNEL_ID))
def on_join_request(request):
    if not request.invite_link:
        return
    user_id = str(request.from_user.id)
    try:
        ensure_extra_tables()
        with closing(_db()) as conn:
            binding = conn.execute(
                "SELECT user_id, expires_at FROM member_invites WHERE invite_link = ?",
                (request.invite_link.invite_link,),
            ).fetchone()
        if not binding:
            # Leave invitations from outside the bot to the channel administrators.
            return
        if binding[0] == user_id and binding[1] > int(time.time()) and user_has_access(user_id):
            bot.approve_chat_join_request(request.chat.id, request.from_user.id)
        else:
            bot.decline_chat_join_request(request.chat.id, request.from_user.id)
    except (sqlite3.Error, apihelper.ApiException, requests.RequestException) as error:
        logger.warning("Не удалось обработать заявку: %s", type(error).__name__)


@bot.callback_query_handler(func=lambda call: call.data == "get_channel_link")
def channel_link_callback(call):
    if add_user_to_channel(call.from_user.id):
        bot.answer_callback_query(call.id)
    else:
        bot.answer_callback_query(call.id, "Ссылка недоступна. Проверьте статус подписки.")


@bot.message_handler(commands=["link"])
def link_command(message):
    if message.chat.type == "private" and not add_user_to_channel(message.from_user.id):
        bot.send_message(message.chat.id, "Ссылка недоступна. Проверьте подписку или напишите в поддержку.")


def remove_user_from_channel(user_id):
    try:
        # The Bot API removes a member and leaves the user able to join again.
        return bool(bot.unban_chat_member(CHANNEL_ID, user_id, only_if_banned=False))
    except (apihelper.ApiException, requests.RequestException) as error:
        logger.warning("Не удалось снять доступ к каналу: %s", type(error).__name__)
        return False

# Функция для отправки уведомления администратору
def notify_admin(message):
    if not ADMIN_ID:
        logger.warning("ID администратора не указан. Уведомление не отправлено.")
        return False
    
    try:
        bot.send_message(
            ADMIN_ID,
            message,
            parse_mode="HTML"
        )
        logger.debug("Уведомление отправлено администратору")
        return True
    except Exception as e:
        logger.warning("Уведомление администратору не отправлено: %s", type(e).__name__)
        return False


# Функция для показа меню выбора периода подписки
def show_subscription_menu(message):
    """
    Показывает меню выбора периода подписки
    """
    # Получаем список доступных подписок
    subscriptions = get_available_subscriptions()
    if not subscriptions:
        markup = types.InlineKeyboardMarkup(row_width=1)
        btn_menu = types.InlineKeyboardButton('🔙 Главное меню', callback_data='show_menu')
        markup.add(btn_menu)
        
        try:
            bot.edit_message_text(
                "Произошла ошибка при получении списка подписок. Пожалуйста, попробуйте позже.",
                chat_id=message.chat.id,
                message_id=message.message_id,
                reply_markup=markup
            )
        except Exception as e:
            bot.send_message(
                message.chat.id,
                "Произошла ошибка при получении списка подписок. Пожалуйста, попробуйте позже.",
                reply_markup=markup
            )
        return
    
    # Для каждой подписки создаем отдельное сообщение с кнопками периодов
    for sub in subscriptions:
        markup = types.InlineKeyboardMarkup(row_width=1)
        
        # Создаем кнопки для каждого периода
        for price in sub["prices"]:
            period_text = PERIOD_TRANSLATIONS.get(price["periodicity"], price["periodicity"])
            rub_amount = price["currencies"].get("RUB", 0)
            button_text = f"{period_text} - {rub_amount} ₽"
            
            # Сокращаем periodicity для callback_data
            short_period = {
                "MONTHLY": "1m",
                "PERIOD_90_DAYS": "3m",
                "PERIOD_180_DAYS": "6m",
                "PERIOD_YEAR": "1y"
            }.get(price["periodicity"], price["periodicity"])
            
            callback_data = f"p|{sub['offer_id']}|{short_period}"
            markup.add(types.InlineKeyboardButton(text=button_text, callback_data=callback_data))
        
        # Добавляем кнопку возврата в меню
        markup.add(types.InlineKeyboardButton('🔙 Главное меню', callback_data='show_menu'))
        
        message_text = f"<b>{sub['name']}</b>\n\n{sub['description']}\n\nВыберите период подписки:"
        
        try:
            bot.edit_message_text(
                message_text,
                chat_id=message.chat.id,
                message_id=message.message_id,
                reply_markup=markup,
                parse_mode="HTML"
            )
        except Exception as e:
            bot.send_message(
                message.chat.id,
                message_text,
                reply_markup=markup,
                parse_mode="HTML"
            )

# Функция для показа главного меню
def show_main_menu(message):
    markup = types.InlineKeyboardMarkup(row_width=1)
    
    # Проверяем статус подписки для определения доступных кнопок
    subscription = check_subscription_status(message.chat.id)
    
    # Общие кнопки
    btn_about = types.InlineKeyboardButton('🔍 Подробнее о канале', callback_data='show_about')
    
    # Создаем кнопку поддержки только если SUPPORT_USERNAME задан
    btn_support = None
    if SUPPORT_USERNAME:
        btn_support = types.InlineKeyboardButton('📞 Поддержка', url=f"https://t.me/{SUPPORT_USERNAME}")

    if subscription["status"] in ["active", "cancelled"]:
        # Кнопки для активной или отмененной подписки
        btn_status = types.InlineKeyboardButton('ℹ️ Статус подписки', callback_data='show_status')
        markup.add(btn_status)
        
        markup.add(types.InlineKeyboardButton("📺 Перейти в канал", callback_data="get_channel_link"))
            
        markup.add(btn_about)
        if btn_support: # Добавляем кнопку поддержки, если она была создана
            markup.add(btn_support)
        
    else:
        # Кнопки для неактивной подписки
        btn_subscribe = types.InlineKeyboardButton('💳 Оформить подписку', callback_data='show_subscribe')
        btn_status = types.InlineKeyboardButton('ℹ️ Статус подписки', callback_data='show_status')
        markup.add(btn_subscribe)
        markup.add(btn_status)
        markup.add(btn_about)
        if btn_support: # Добавляем кнопку поддержки, если она была создана
            markup.add(btn_support)
        
    # Отправляем меню отдельным сообщением
    try:
        bot.send_message( # Используем send_message для надежности
            message.chat.id,
            "⠀⠀⠀⠀⠀Меню подписчика⠀⠀⠀⠀⠀",
            reply_markup=markup,
            parse_mode="HTML"
        )
    except Exception as e:
        logger.error(f"Ошибка при отправке главного меню пользователю {message.chat.id}: {str(e)}")
# Обработчик для кнопки отмены подписки
@bot.callback_query_handler(func=lambda call: call.data.startswith('cancel_'))
def cancel_subscription_callback(call):
    user_id = call.from_user.id
    confirmed = call.data.endswith("_confirmed")
    contract = call.data.removeprefix("cancel_").removesuffix("_confirmed")
    subscription = check_subscription_status(user_id)
    if not contract or subscription.get("contract_id") != contract or subscription["status"] != "active":
        bot.answer_callback_query(call.id, "Подписка изменилась. Откройте актуальный статус.", show_alert=True)
        return
    bot.answer_callback_query(call.id)
    if not confirmed:
        end = _utc_datetime(subscription.get("end_date"))
        date = end.strftime("%d.%m.%Y") if end else "конца оплаченного срока"
        markup = types.InlineKeyboardMarkup(row_width=1)
        markup.add(
            types.InlineKeyboardButton("✅ Да, отписаться", callback_data=f"cancel_{contract}_confirmed"),
            types.InlineKeyboardButton("🔙 Нет, вернуться", callback_data="show_status"),
        )
        bot.send_message(
            call.message.chat.id,
            f"Отключить автопродление? Доступ к каналу останется до {date}.",
            reply_markup=markup,
        )
        return
    cancelled, message = cancel_subscription(user_id, contract)
    bot.send_message(call.message.chat.id, message)
    if cancelled:
        try:
            bot.delete_message(call.message.chat.id, call.message.message_id)
        except apihelper.ApiTelegramException:
            logger.debug("Старое меню отмены не удалилось")
        show_main_menu(call.message)

# Обработчик для кнопки "Подробнее о канале"
@bot.callback_query_handler(func=lambda call: call.data == 'show_about')
def show_about_callback(call):
    try:
        # Удаляем предыдущее сообщение с меню
        bot.delete_message(call.message.chat.id, call.message.message_id)
    except apihelper.ApiTelegramException as e:
        logger.warning(f"Не удалось удалить сообщение {call.message.message_id} в чате {call.message.chat.id}: {e}")
    
    about_text = """В ЗАКРЫТОМ КАНАЛЕ:

✅ Хиты на бурятском — «Шрек», «Кунг-фу Панда» и другие любимые мультфильмы. Мы постоянно пополняем коллекцию.

✅ Вы — наш генеральный партнёр. Ваша подписка помогает создавать новые мультфильмы и фильмы на бурятском языке.

Вместе мы создадим индустрию бурятского кино.
Сделаем родной язык — модным, сильным и вечным."""

    # Отправляем информацию о канале
    bot.send_message(
        call.message.chat.id,
        about_text
    )
    
    # Проверяем статус подписки
    subscription = check_subscription_status(call.from_user.id)
    
    # Показываем меню
    markup = types.InlineKeyboardMarkup(row_width=1)
    
    # Если нет активной подписки, добавляем кнопку подписки
    if subscription["status"] != "active":
        btn_subscribe = types.InlineKeyboardButton('💳 Оформить подписку', callback_data='show_subscribe')
        markup.add(btn_subscribe)
        
    btn_back = types.InlineKeyboardButton('🔙 Главное меню', callback_data='show_menu')
    markup.add(btn_back)
    
    # Отправляем меню отдельным сообщением
    bot.send_message(
        call.message.chat.id,
        "⠀⠀⠀⠀⠀Меню подписчика⠀⠀⠀⠀⠀",
        reply_markup=markup
    )

# Обработчик для кнопки "Статус подписки"
@bot.callback_query_handler(func=lambda call: call.data == 'show_status')
def show_status_callback(call):
    bot.answer_callback_query(call.id)
    _send_subscription_status(call.message.chat.id, call.from_user.id)

# Обработчик для inline-кнопок основного меню
@bot.callback_query_handler(func=lambda call: call.data in ['show_subscribe', 'show_status', 'show_support', 'show_menu'])
def process_main_menu(call):
    try:
        if call.data == 'show_subscribe':
            subscribe_command(call.message, sender_id=call.from_user.id)
        elif call.data == 'show_status':
            show_status_callback(call)
        elif call.data == 'show_support':
            if SUPPORT_USERNAME:
                bot.answer_callback_query(
                    call.id,
                    "Перенаправляем в чат поддержки...",
                    show_alert=False
                )
            else:
                bot.answer_callback_query(
                    call.id,
                    "❌ Извините, служба поддержки временно недоступна",
                    show_alert=True
                )
        elif call.data == 'show_menu':
            show_main_menu(call.message)
        
    except Exception as e:
        logger.error(f"Ошибка при обработке кнопки меню: {str(e)}")
        bot.answer_callback_query(call.id, "Произошла ошибка. Попробуйте позже.")

# Обработчик для выбора периода оплаты
@bot.callback_query_handler(func=lambda call: call.data.startswith('p|'))
def process_payment_callback(call):
    try:
        # Получаем ID пользователя из callback
        user_id = call.from_user.id
        
        # Разбираем данные из callback
        parts = call.data.split('|')
        if len(parts) != 3:
            raise ValueError("Неверный формат данных callback")
        
        _, offer_id, short_period = parts
        
        # Преобразуем короткий период обратно в полный
        period_map = {
            "1m": "MONTHLY",
            "3m": "PERIOD_90_DAYS",
            "6m": "PERIOD_180_DAYS",
            "1y": "PERIOD_YEAR"
        }
        periodicity = period_map.get(short_period, short_period)
        
        # Получаем информацию о подписке для отображения цен
        subscriptions = get_available_subscriptions()
        if not subscriptions:
            raise ValueError("Не удалось получить информацию о подписке")
        
        # Ищем нужную подписку и период
        subscription = next((sub for sub in subscriptions if sub["offer_id"] == offer_id), None)
        if not subscription:
            raise ValueError("Подписка не найдена")
        
        price_info = next((p for p in subscription["prices"] if p["periodicity"] == periodicity), None)
        if not price_info:
            raise ValueError("Информация о ценах не найдена")
        
        # Создаем кнопки выбора валюты
        markup = types.InlineKeyboardMarkup(row_width=1)
    
        # Добавляем кнопки для каждой доступной валюты
        for currency, amount in price_info["currencies"].items():
            currency_symbol = CURRENCY_TRANSLATIONS.get(currency, currency)
            button_text = f"Оплатить {amount} {currency_symbol}"
            # Сокращаем offer_id до первых 20 символов, этого должно быть достаточно для уникальности
            short_offer_id = offer_id[:20]
            callback_data = f"c|{short_offer_id}|{short_period}|{currency}"
            markup.add(types.InlineKeyboardButton(text=button_text, callback_data=callback_data))
        
        # Добавляем кнопку "Назад"
        markup.add(types.InlineKeyboardButton('← Назад к выбору периода', callback_data='show_subscribe'))
        
        period_text = PERIOD_TRANSLATIONS.get(periodicity, periodicity)
        bot.edit_message_text(
            f"Выберите способ оплаты подписки на {period_text}:",
            call.message.chat.id,
            call.message.message_id,
            reply_markup=markup
        )
        
    except Exception as e:

        logger.error(f"Ошибка при обработке callback выбора периода: {str(e)}")
        bot.answer_callback_query(
            call.id,
            "Произошла ошибка. Пожалуйста, попробуйте позже."
        )

# Добавляем новую функцию для сокращения ссылки
def shorten_payment_url(payment_url: str) -> str:
    if not USERNAME or not PASSWORD:
        return payment_url
    try:
        response = requests.post(
            "http://localhost:8000/shorten", json={"original_url": payment_url},
            auth=(USERNAME, PASSWORD), timeout=(2, 3),
        )
        if response.status_code == 200:
            short_code = response.json().get("short_code")
            if isinstance(short_code, str) and short_code.isascii() and short_code.isalnum():
                return f"https://buryat-films.ru/payment/{short_code}"
        logger.warning("Не удалось сократить платёжную ссылку: HTTP %s", response.status_code)
    except (requests.RequestException, ValueError, AttributeError) as error:
        logger.warning("Не удалось сократить платёжную ссылку: %s", type(error).__name__)
    return payment_url

# Модифицируем функцию process_currency_callback
@bot.callback_query_handler(func=lambda call: call.data.startswith('c|'))
def process_currency_callback(call):
    try:
        # Получаем ID пользователя из callback
        user_id = call.from_user.id
        logger.info(f"Обработка выбора валюты для пользователя {user_id}")
        
        # Разбираем данные из callback
        parts = call.data.split('|')
        if len(parts) != 4:
            raise ValueError("Неверный формат данных callback")
        
        _, short_offer_id, short_period, currency = parts
        
        # Получаем полный offer_id
        subscriptions = get_available_subscriptions()
        full_offer_id = next((sub["offer_id"] for sub in subscriptions or []
                        if sub["offer_id"].startswith(short_offer_id)), None)
        
        if not full_offer_id:
            raise ValueError("Подписка не найдена")
            
        # Преобразуем короткий период обратно в полный
        period_map = {
            "1m": "MONTHLY",
            "3m": "PERIOD_90_DAYS",
            "6m": "PERIOD_180_DAYS",
            "1y": "PERIOD_YEAR"
        }
        periodicity = period_map.get(short_period)
        
        # Создаем ссылку на оплату с полным offer_id
        payment_data = create_payment_link(user_id, full_offer_id, periodicity, currency)
        
        if not payment_data:
            raise ValueError("Не удалось создать ссылку на оплату")
        
        # Получаем ссылку из ответа
        payment_url = payment_data.get('paymentUrl')
        if not payment_url:
            raise ValueError("В ответе отсутствует ссылка на оплату")
        
        # Сокращаем ссылку
        short_payment_url = shorten_payment_url(payment_url)
        
        # Создаем клавиатуру с кнопками
        markup = types.InlineKeyboardMarkup(row_width=1)
        pay_button = types.InlineKeyboardButton('💳 Перейти к оплате', url=short_payment_url)
        back_button = types.InlineKeyboardButton('← Назад к выбору периода', callback_data='show_subscribe')
        markup.add(pay_button)
        markup.add(back_button)
        
        # Отправляем сообщение с кнопкой оплаты
        bot.edit_message_text(
            "Для оплаты подписки нажмите на кнопку ниже:",
            call.message.chat.id,
            call.message.message_id,
            reply_markup=markup
        )
        
        # Отмечаем callback как обработанный
        bot.answer_callback_query(call.id)
        
        # Логируем успешное создание ссылки
        logger.info(f"Успешно создана ссылка на оплату для пользователя {user_id}")
        
    except Exception as e:
        logger.error(f"Ошибка при создании ссылки на оплату: {str(e)}", exc_info=True)
        bot.answer_callback_query(
            call.id,
            "Произошла ошибка при создании ссылки на оплату. Попробуйте позже."
        )

# Добавляем функцию для расчета оставшихся дней подписки
def calculate_days_left(timestamp, periodicity):
    # Преобразуем строку в datetime
    start_date = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    
    # Определяем длительность периода в днях
    period_days = {
        "MONTHLY": 30,
        "PERIOD_90_DAYS": 90,
        "PERIOD_180_DAYS": 180,
        "PERIOD_YEAR": 365
    }
    
    days = period_days.get(periodicity, 30)  # По умолчанию 30 дней
    end_date = start_date + timedelta(days=days)
    
    # Вычисляем оставшееся время
    days_left = (end_date - datetime.now(end_date.tzinfo)).days
    
    return max(0, days_left)  # Возвращаем 0, если подписка уже закончилась

def _remove_expired_subscription(user_id, snapshot):
    with closing(_db()) as conn:
        current = conn.execute(
            "SELECT status, subscription_end_date, last_payment_id FROM channel_members WHERE user_id = ?",
            (user_id,),
        ).fetchone()
    if current != snapshot:
        return False

    # Failed Telegram reads leave the row available for the next retry.
    chat_member = bot.get_chat_member(CHANNEL_ID, user_id)
    still_member = chat_member.status not in ("left", "kicked")
    if still_member and not remove_user_from_channel(user_id):
        return False

    status, end_date, payment_id = snapshot
    with closing(_db()) as conn, conn:
        update = conn.execute(
            """UPDATE channel_members SET status = 'removed'
               WHERE user_id = ? AND status = ? AND subscription_end_date = ?
                 AND last_payment_id IS ?""",
            (user_id, status, end_date, payment_id),
        )
        if update.rowcount:
            conn.execute("DELETE FROM subscription_reminders WHERE user_id = ?", (user_id,))

    if not update.rowcount:
        # If a renewal was committed during the Telegram call, restore the invite.
        if still_member and user_has_access(user_id):
            add_user_to_channel(user_id)
        return False
    return True


def check_subscription_expiration():
    try:
        with closing(_db()) as conn:
            members = conn.execute(
                """SELECT user_id, status, subscription_end_date, last_payment_id
                   FROM channel_members
                   WHERE status IN ('active', 'cancelled') AND subscription_end_date IS NOT NULL"""
            ).fetchall()
    except sqlite3.Error as error:
        logger.error("Не удалось проверить сроки подписок: %s", type(error).__name__)
        return

    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    for user_id, status, end_value, payment_id in members:
        end_date = _utc_datetime(end_value)
        if not end_date or end_date > now:
            continue
        try:
            days_after_expiry = (now - end_date).days
            if days_after_expiry >= GRACE_PERIOD_DAYS:
                if _remove_expired_subscription(user_id, (status, end_value, payment_id)):
                    notify_admin(f"Платный доступ завершён для пользователя {escape(str(user_id))}.")
                    bot.send_message(
                        user_id,
                        "❌ Срок действия вашей подписки истёк. Доступ к каналу прекращён.\n"
                        "Чтобы вернуться, оформите подписку через /subscribe.",
                    )
                continue

            with closing(_db()) as conn:
                reminder = conn.execute(
                    "SELECT last_reminder_at FROM subscription_reminders WHERE user_id = ?", (user_id,),
                ).fetchone()
            if reminder and reminder[0] == today:
                continue
            if bot.get_chat_member(CHANNEL_ID, user_id).status in ("left", "kicked"):
                continue
            bot.send_message(
                user_id,
                "⚠️ Срок подписки истёк.\n"
                f"Дней льготного периода осталось: {GRACE_PERIOD_DAYS - days_after_expiry}.\n"
                "Чтобы сохранить доступ, оформите подписку через /subscribe.",
            )
            with closing(_db()) as conn, conn:
                conn.execute(
                    """INSERT INTO subscription_reminders (user_id, last_reminder_at)
                       SELECT user_id, ? FROM channel_members
                       WHERE user_id = ? AND status = ? AND subscription_end_date = ?
                         AND last_payment_id IS ?
                       ON CONFLICT(user_id) DO UPDATE SET last_reminder_at = excluded.last_reminder_at""",
                    (today, user_id, status, end_value, payment_id),
                )
        except (apihelper.ApiException, requests.RequestException, sqlite3.Error) as error:
            logger.warning("Не удалось завершить проверку срока: %s", type(error).__name__)

def _send_subscription_status(chat_id, user_id):
    subscription = check_subscription_status(user_id)
    status = subscription["status"]
    markup = types.InlineKeyboardMarkup(row_width=1)
    if status in ("active", "cancelled"):
        end = _utc_datetime(subscription.get("end_date"))
        date = end.strftime("%d.%m.%Y") if end else "не указана"
        state = "✅ У вас активная подписка!" if status == "active" else "ℹ️ Автопродление отключено."
        message = f"{state}\n\nДоступ к каналу действует до: {date}"
        markup.add(types.InlineKeyboardButton("📺 Перейти в канал", callback_data="get_channel_link"))
        contract_id = subscription.get("contract_id")
        if status == "active" and contract_id:
            markup.add(types.InlineKeyboardButton("❌ Отключить автопродление", callback_data=f"cancel_{contract_id}"))
    elif status == "error":
        message = "Не удалось проверить подписку. Попробуйте позже или напишите в поддержку."
    else:
        message = "❌ У вас нет активной подписки. Чтобы получить доступ, оформите подписку."
        markup.add(types.InlineKeyboardButton("💳 Оформить подписку", callback_data="show_subscribe"))
    if SUPPORT_USERNAME:
        markup.add(types.InlineKeyboardButton("📞 Поддержка", url=f"https://t.me/{SUPPORT_USERNAME}"))
    markup.add(types.InlineKeyboardButton("🔙 Главное меню", callback_data="show_menu"))
    bot.send_message(chat_id, message, reply_markup=markup)


@bot.message_handler(commands=['status'])
def status_command(message):
    _send_subscription_status(message.chat.id, message.from_user.id)

# Добавляем новый обработчик для команды рассылки
@bot.message_handler(commands=['broadcast'])
def broadcast_command(message):
    try:
        user_id = str(message.from_user.id)
        
        # Проверяем, является ли пользователь администратором
        if user_id != str(ADMIN_ID):
            bot.reply_to(message, "❌ У вас нет прав для использования этой команды.")
            return
        
        # Проверяем наличие текста для рассылки
        command_parts = message.text.split(maxsplit=1)
        if len(command_parts) < 2:
            bot.reply_to(
                message,
                "ℹ️ Использование команды:\n"
                "/broadcast <текст сообщения>\n\n"
                "Поддерживается HTML-разметка."
            )
            return
        
        broadcast_text = command_parts[1]
        
        # Получаем список всех пользователей из базы данных
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        
        # Получаем уникальных пользователей из таблицы channel_members
        cursor.execute('SELECT DISTINCT user_id FROM channel_members')
        users = cursor.fetchall()
        
        # Добавляем пользователей из таблицы payments, которых нет в channel_members
        cursor.execute('''
        SELECT DISTINCT SUBSTR(buyer_email, 1, INSTR(buyer_email, '@') - 1) 
        FROM payments 
        WHERE buyer_email NOT IN (
            SELECT user_id || '@t.me' 
            FROM channel_members
        )
        ''')
        additional_users = cursor.fetchall()
        
        conn.close()
        
        # Объединяем списки пользователей
        all_users = list(set([user[0] for user in users + additional_users]))
        
        # Отправляем статус о начале рассылки
        status_message = bot.reply_to(
            message,
            f"📤 Начинаю рассылку...\n"
            f"Всего получателей: {len(all_users)}"
        )
        
        # Счетчики для статистики
        successful = 0
        failed = 0
        
        # Выполняем рассылку
        for user_id in all_users:
            try:
                bot.send_message(
                    user_id,
                    broadcast_text,
                    parse_mode="HTML",
                    disable_web_page_preview=True
                )
                successful += 1
                
                # Обновляем статус каждые 10 отправленных сообщений
                if (successful + failed) % 10 == 0:
                    bot.edit_message_text(
                        f"📤 Отправка сообщений...\n"
                        f"Успешно: {successful}\n"
                        f"Ошибок: {failed}\n"
                        f"Всего: {len(all_users)}",
                        chat_id=status_message.chat.id,
                        message_id=status_message.message_id
                    )
                
                # Задержка между отправками, чтобы избежать ограничений Telegram
                time.sleep(0.1)
                
            except Exception as e:
                logger.error(f"Ошибка при отправке сообщения пользователю {user_id}: {str(e)}")
                failed += 1
        
        # Отправляем итоговый отчет
        bot.edit_message_text(
            f"✅ Рассылка завершена\n\n"
            f"📊 Статистика:\n"
            f"Успешно доставлено: {successful}\n"
            f"Ошибок доставки: {failed}\n"
            f"Всего получателей: {len(all_users)}",
            chat_id=status_message.chat.id,
            message_id=status_message.message_id
        )
        
    except Exception as e:
        logger.error(f"Ошибка при выполнении рассылки: {str(e)}")
        bot.reply_to(message, "❌ Произошла ошибка при выполнении рассылки.")


# Обработчик для команды /subscribe
@bot.message_handler(commands=['subscribe'])
def subscribe_command(message, sender_id=None):
    user_id = sender_id if sender_id is not None else message.from_user.id
   
    # Проверяем, есть ли уже активная подписка
    subscription = check_subscription_status(user_id)
    if subscription["status"] == "active":
        markup = types.InlineKeyboardMarkup(row_width=1)
        btn_status = types.InlineKeyboardButton('ℹ️ Проверить статус', callback_data='show_status')
        btn_menu = types.InlineKeyboardButton('🔙 Главное меню', callback_data='show_menu')
        markup.add(btn_status)
        markup.add(btn_menu)
        
        try:
            bot.edit_message_text(
                "У вас уже есть активная подписка!",
                chat_id=message.chat.id,
                message_id=message.message_id,
            reply_markup=markup
        )
        except Exception as e:
            bot.send_message(
                message.chat.id,
                "У вас уже есть активная подписка!",
                reply_markup=markup
            )
        return
    
    show_subscription_menu(message)

# Обработчик для команды /start
@bot.message_handler(commands=['start'])
def start_command(message):
    user_id = message.from_user.id
    username = message.from_user.username or f"user_{user_id}"
    
    logger.info(f"Пользователь {username} (ID: {user_id}) запустил бота")
    
    # Отправляем приветственное сообщение
    bot.send_message(
        message.chat.id,
        MAIN_MESSAGE,
        parse_mode="HTML"
    )
    
    # Затем показываем меню
    show_main_menu(message)



# Функция проверки подписок
def check_subscriptions_periodically():
    while True:
        try:
            # Проверяем существование таблицы перед запросом
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='payments'")
            table_exists = cursor.fetchone()
            conn.close()
            
            if table_exists:
                check_subscription_expiration()
                logger.info("Выполнена проверка активных подписок")
            else:
                logger.warning("Таблица payments еще не создана. Пропускаем проверку подписок.")
                
        except Exception as e:
            logger.error(f"Ошибка при периодической проверке подписок: {str(e)}")
        
        # Проверяем каждый час
        time.sleep(3600)

# Функция для запуска бота
def run_bot():
    logger.info("Запуск бота...")
    
    # Проверяем наличие токена
    if not BOT_TOKEN:
        logger.error("Не указан токен бота (BOT_TOKEN). Бот не будет запущен.")
        return
        
    if not CHANNEL_ID:
        logger.warning("Не указан ID канала (CHANNEL_ID). Функции работы с каналом будут недоступны.")
    
    # Запускаем периодические проверки один раз при запуске
    try:
        # Запускаем периодическую проверку подписок в отдельном потоке
        subscription_thread = threading.Thread(target=check_subscriptions_periodically)
        subscription_thread.daemon = True
        subscription_thread.start()
    except Exception as e:
        logger.error(f"Ошибка при запуске фоновых потоков: {str(e)}")

    while True:
        try:
            # Запускаем бота с увеличенными таймаутами
            # interval=3: увеличиваем интервал между запросами
            # timeout=30: увеличиваем таймаут соединения
            bot.polling(none_stop=True, interval=3, timeout=30,
                        allowed_updates=["message", "callback_query", "chat_join_request"])
        except requests.exceptions.ReadTimeout as e:
            logger.warning(f"Таймаут при обращении к Telegram API: {str(e)}. Перезапуск бота...")
            time.sleep(5)  # Ожидаем 5 секунд перед повторным запуском
        except Exception as e:
            logger.error(f"Ошибка при работе бота: {str(e)}", exc_info=True)
            time.sleep(10)  # Ожидаем 10 секунд перед повторным запуском

if __name__ == "__main__":
    run_bot()
