import asyncio
import logging
import io
from datetime import datetime, timedelta
from typing import Optional, List, Dict

import aiosqlite
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    Message,
    CallbackQuery,
    BufferedInputFile,
    ReplyKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardRemove,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
import pytz
from dotenv import load_dotenv
import os

load_dotenv()

# ==================== НАСТРОЙКИ ====================
BOT_TOKEN = os.getenv("BOT_TOKEN")
# Часовой пояс по умолчанию (можно менять)
TIMEZONE = pytz.timezone("Europe/Moscow")

# Категории по умолчанию
DEFAULT_INCOME_CATEGORIES = ["Зарплата", "Фриланс", "Подарки", "Инвестиции", "Другое"]
DEFAULT_EXPENSE_CATEGORIES = ["Еда", "Транспорт", "Жильё", "Развлечения", "Здоровье", "Одежда", "Связь", "Другое"]

# ==================== ЛОГИРОВАНИЕ ====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

DB_PATH = "finance.db"

# ==================== БАЗА ДАННЫХ ====================
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                full_name TEXT,
                reminder_enabled INTEGER DEFAULT 1,
                reminder_hour INTEGER DEFAULT 20,
                reminder_minute INTEGER DEFAULT 0,
                created_at TEXT
            )
        """)
        # Миграция: добавляем колонки, если их ещё нет
        try:
            await db.execute("ALTER TABLE users ADD COLUMN reminder_hour INTEGER DEFAULT 20")
        except Exception:
            pass
        try:
            await db.execute("ALTER TABLE users ADD COLUMN reminder_minute INTEGER DEFAULT 0")
        except Exception:
            pass

        await db.execute("""
            CREATE TABLE IF NOT EXISTS transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                type TEXT CHECK(type IN ('income', 'expense')),
                amount REAL,
                category TEXT,
                description TEXT,
                created_at TEXT,
                FOREIGN KEY (user_id) REFERENCES users(user_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS fixed_payments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                name TEXT,
                amount REAL,
                day_of_month INTEGER,
                is_active INTEGER DEFAULT 1,
                FOREIGN KEY (user_id) REFERENCES users(user_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS paid_fixed (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fixed_id INTEGER,
                user_id INTEGER,
                month TEXT,
                paid_at TEXT,
                FOREIGN KEY (fixed_id) REFERENCES fixed_payments(id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS categories (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                type TEXT CHECK(type IN ('income', 'expense')),
                name TEXT,
                UNIQUE(user_id, type, name)
            )
        """)
        await db.commit()


async def add_user(user_id: int, username: str, full_name: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT OR IGNORE INTO users 
               (user_id, username, full_name, created_at, reminder_hour, reminder_minute) 
               VALUES (?, ?, ?, ?, 20, 0)""",
            (user_id, username, full_name, datetime.now(TIMEZONE).isoformat())
        )
        # Добавляем категории по умолчанию, если их ещё нет
        for cat in DEFAULT_INCOME_CATEGORIES:
            await db.execute(
                "INSERT OR IGNORE INTO categories (user_id, type, name) VALUES (?, 'income', ?)",
                (user_id, cat)
            )
        for cat in DEFAULT_EXPENSE_CATEGORIES:
            await db.execute(
                "INSERT OR IGNORE INTO categories (user_id, type, name) VALUES (?, 'expense', ?)",
                (user_id, cat)
            )
        await db.commit()


async def get_user_reminder(user_id: int) -> tuple:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT reminder_hour, reminder_minute, reminder_enabled FROM users WHERE user_id = ?",
            (user_id,)
        )
        row = await cursor.fetchone()
        if row:
            return row["reminder_hour"], row["reminder_minute"], bool(row["reminder_enabled"])
        return 20, 0, True


async def set_user_reminder(user_id: int, hour: int, minute: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET reminder_hour = ?, reminder_minute = ? WHERE user_id = ?",
            (hour, minute, user_id)
        )
        await db.commit()


async def toggle_reminder(user_id: int, enabled: bool):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET reminder_enabled = ? WHERE user_id = ?",
            (1 if enabled else 0, user_id)
        )
        await db.commit()


async def add_transaction(user_id: int, type_: str, amount: float, category: str, description: str = ""):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO transactions (user_id, type, amount, category, description, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (user_id, type_, amount, category, description, datetime.now(TIMEZONE).isoformat())
        )
        await db.commit()


async def get_today_summary(user_id: int) -> dict:
    today = datetime.now(TIMEZONE).strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """
            SELECT type, SUM(amount) as total
            FROM transactions
            WHERE user_id = ? AND date(created_at) = ?
            GROUP BY type
            """,
            (user_id, today)
        )
        rows = await cursor.fetchall()
        income = expense = 0.0
        for row in rows:
            if row["type"] == "income":
                income = row["total"] or 0.0
            else:
                expense = row["total"] or 0.0
        return {"income": income, "expense": expense, "balance": income - expense}


async def get_month_summary(user_id: int) -> dict:
    now = datetime.now(TIMEZONE)
    month_start = now.replace(day=1).strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """
            SELECT type, SUM(amount) as total
            FROM transactions
            WHERE user_id = ? AND date(created_at) >= ?
            GROUP BY type
            """,
            (user_id, month_start)
        )
        rows = await cursor.fetchall()
        income = expense = 0.0
        for row in rows:
            if row["type"] == "income":
                income = row["total"] or 0.0
            else:
                expense = row["total"] or 0.0
        return {"income": income, "expense": expense, "balance": income - expense}


async def get_expenses_by_category(user_id: int, days: int = 30) -> Dict[str, float]:
    since = (datetime.now(TIMEZONE) - timedelta(days=days)).strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """
            SELECT category, SUM(amount) as total
            FROM transactions
            WHERE user_id = ? AND type = 'expense' AND date(created_at) >= ?
            GROUP BY category
            ORDER BY total DESC
            """,
            (user_id, since)
        )
        rows = await cursor.fetchall()
        return {row["category"]: row["total"] for row in rows}


async def get_daily_totals(user_id: int, days: int = 14) -> List[dict]:
    since = (datetime.now(TIMEZONE) - timedelta(days=days - 1)).strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """
            SELECT date(created_at) as day, type, SUM(amount) as total
            FROM transactions
            WHERE user_id = ? AND date(created_at) >= ?
            GROUP BY day, type
            ORDER BY day
            """,
            (user_id, since)
        )
        rows = await cursor.fetchall()
    
    # Собираем по дням
    data = {}
    for i in range(days):
        d = (datetime.now(TIMEZONE) - timedelta(days=days - 1 - i)).strftime("%Y-%m-%d")
        data[d] = {"income": 0.0, "expense": 0.0}
    
    for row in rows:
        day = row["day"]
        if day in data:
            data[day][row["type"]] = row["total"] or 0.0
    
    return [{"day": k, **v} for k, v in sorted(data.items())]


async def get_recent_transactions(user_id: int, limit: int = 15) -> list:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """
            SELECT id, type, amount, category, description, created_at
            FROM transactions
            WHERE user_id = ?
            ORDER BY created_at DESC
            LIMIT ?
            """,
            (user_id, limit)
        )
        return await cursor.fetchall()


async def get_transaction_by_id(user_id: int, tx_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM transactions WHERE id = ? AND user_id = ?",
            (tx_id, user_id)
        )
        return await cursor.fetchone()


async def update_transaction(user_id: int, tx_id: int, amount: float = None, category: str = None, description: str = None):
    async with aiosqlite.connect(DB_PATH) as db:
        tx = await get_transaction_by_id(user_id, tx_id)
        if not tx:
            return False
        new_amount = amount if amount is not None else tx["amount"]
        new_category = category if category is not None else tx["category"]
        new_description = description if description is not None else (tx["description"] or "")
        await db.execute(
            "UPDATE transactions SET amount = ?, category = ?, description = ? WHERE id = ? AND user_id = ?",
            (new_amount, new_category, new_description, tx_id, user_id)
        )
        await db.commit()
        return True


async def delete_transaction(user_id: int, tx_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "DELETE FROM transactions WHERE id = ? AND user_id = ?",
            (tx_id, user_id)
        )
        await db.commit()
        return cursor.rowcount > 0


async def add_fixed_payment(user_id: int, name: str, amount: float, day: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO fixed_payments (user_id, name, amount, day_of_month) VALUES (?, ?, ?, ?)",
            (user_id, name, amount, day)
        )
        await db.commit()


async def get_fixed_payments(user_id: int) -> list:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM fixed_payments WHERE user_id = ? AND is_active = 1 ORDER BY day_of_month",
            (user_id,)
        )
        return await cursor.fetchall()


async def get_remaining_fixed(user_id: int) -> dict:
    now = datetime.now(TIMEZONE)
    current_month = now.strftime("%Y-%m")
    current_day = now.day

    fixed = await get_fixed_payments(user_id)
    total_amount = sum(p["amount"] for p in fixed)
    
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT fixed_id FROM paid_fixed WHERE user_id = ? AND month = ?",
            (user_id, current_month)
        )
        paid_ids = {row["fixed_id"] for row in await cursor.fetchall()}

    remaining_list = []
    remaining_sum = paid_sum = 0.0

    for p in fixed:
        if p["id"] in paid_ids:
            paid_sum += p["amount"]
        else:
            remaining_list.append(p)
            remaining_sum += p["amount"]

    return {
        "total": total_amount,
        "paid": paid_sum,
        "remaining": remaining_sum,
        "remaining_list": remaining_list,
        "current_day": current_day
    }


async def mark_fixed_paid(user_id: int, fixed_id: int) -> bool:
    current_month = datetime.now(TIMEZONE).strftime("%Y-%m")
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "SELECT id FROM paid_fixed WHERE fixed_id = ? AND user_id = ? AND month = ?",
            (fixed_id, user_id, current_month)
        )
        if await cursor.fetchone():
            return False
        await db.execute(
            "INSERT INTO paid_fixed (fixed_id, user_id, month, paid_at) VALUES (?, ?, ?, ?)",
            (fixed_id, user_id, current_month, datetime.now(TIMEZONE).isoformat())
        )
        await db.commit()
        return True


async def delete_fixed(user_id: int, fixed_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE fixed_payments SET is_active = 0 WHERE id = ? AND user_id = ?",
            (fixed_id, user_id)
        )
        await db.commit()


async def get_fixed_by_id(user_id: int, fixed_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM fixed_payments WHERE id = ? AND user_id = ? AND is_active = 1",
            (fixed_id, user_id)
        )
        return await cursor.fetchone()


async def update_fixed_payment(user_id: int, fixed_id: int, name: str = None, amount: float = None, day: int = None):
    async with aiosqlite.connect(DB_PATH) as db:
        payment = await get_fixed_by_id(user_id, fixed_id)
        if not payment:
            return False
        new_name = name if name is not None else payment["name"]
        new_amount = amount if amount is not None else payment["amount"]
        new_day = day if day is not None else payment["day_of_month"]
        await db.execute(
            "UPDATE fixed_payments SET name = ?, amount = ?, day_of_month = ? WHERE id = ? AND user_id = ?",
            (new_name, new_amount, new_day, fixed_id, user_id)
        )
        await db.commit()
        return True


async def get_categories(user_id: int, type_: str) -> List[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "SELECT name FROM categories WHERE user_id = ? AND type = ? ORDER BY name",
            (user_id, type_)
        )
        rows = await cursor.fetchall()
        return [r[0] for r in rows]


async def add_category(user_id: int, type_: str, name: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        try:
            await db.execute(
                "INSERT INTO categories (user_id, type, name) VALUES (?, ?, ?)",
                (user_id, type_, name.strip())
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def delete_category(user_id: int, type_: str, name: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "DELETE FROM categories WHERE user_id = ? AND type = ? AND name = ?",
            (user_id, type_, name)
        )
        await db.commit()


async def get_users_for_reminder(hour: int, minute: int) -> List[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """
            SELECT user_id FROM users 
            WHERE reminder_enabled = 1 AND reminder_hour = ? AND reminder_minute = ?
            """,
            (hour, minute)
        )
        return [r[0] for r in await cursor.fetchall()]


# ==================== ГРАФИКИ ====================
def create_pie_chart(data: Dict[str, float], title: str) -> bytes:
    if not data:
        fig, ax = plt.subplots(figsize=(8, 6))
        ax.text(0.5, 0.5, "Нет данных", ha="center", va="center", fontsize=16)
        ax.axis("off")
    else:
        labels = list(data.keys())
        sizes = list(data.values())
        fig, ax = plt.subplots(figsize=(9, 7))
        colors = plt.cm.Set3.colors
        wedges, texts, autotexts = ax.pie(
            sizes, labels=None, autopct="%1.1f%%",
            startangle=90, colors=colors[:len(sizes)],
            pctdistance=0.75
        )
        ax.legend(wedges, [f"{l} ({s:,.0f} ₽)" for l, s in zip(labels, sizes)],
                  title="Категории", loc="center left", bbox_to_anchor=(1, 0, 0.5, 1))
        ax.set_title(title, fontsize=14, fontweight="bold", pad=20)
        plt.tight_layout()
    
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=120, bbox_inches="tight")
    plt.close(fig)
    buf.seek(0)
    return buf.read()


def create_bar_chart(daily: List[dict], title: str) -> bytes:
    if not daily:
        fig, ax = plt.subplots(figsize=(10, 5))
        ax.text(0.5, 0.5, "Нет данных", ha="center", va="center", fontsize=16)
        ax.axis("off")
    else:
        days = [d["day"][5:] for d in daily]  # MM-DD
        incomes = [d["income"] for d in daily]
        expenses = [d["expense"] for d in daily]
        
        x = range(len(days))
        width = 0.35
        
        fig, ax = plt.subplots(figsize=(11, 5.5))
        bars1 = ax.bar([i - width/2 for i in x], incomes, width, label="Доход", color="#4CAF50")
        bars2 = ax.bar([i + width/2 for i in x], expenses, width, label="Расход", color="#F44336")
        
        ax.set_ylabel("Сумма, ₽")
        ax.set_title(title, fontsize=14, fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels(days, rotation=45, ha="right")
        ax.legend()
        ax.grid(axis="y", alpha=0.3)
        plt.tight_layout()
    
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=120, bbox_inches="tight")
    plt.close(fig)
    buf.seek(0)
    return buf.read()


# ==================== FSM ====================
class AddTransaction(StatesGroup):
    waiting_for_amount = State()
    waiting_for_category = State()
    waiting_for_description = State()


class AddFixed(StatesGroup):
    waiting_for_name = State()
    waiting_for_amount = State()
    waiting_for_day = State()


class EditFixed(StatesGroup):
    waiting_for_field = State()
    waiting_for_value = State()


class EditTransaction(StatesGroup):
    waiting_for_field = State()
    waiting_for_value = State()
    waiting_for_category = State()


class ManageCategory(StatesGroup):
    waiting_for_type = State()
    waiting_for_name = State()
    waiting_for_delete = State()


class SetReminder(StatesGroup):
    waiting_for_time = State()


# ==================== КЛАВИАТУРЫ ====================
def main_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="➕ Доход"), KeyboardButton(text="➖ Расход")],
            [KeyboardButton(text="📊 Сегодня"), KeyboardButton(text="📅 Месяц")],
            [KeyboardButton(text="📋 История"), KeyboardButton(text="📈 Графики")],
            [KeyboardButton(text="📌 Платежи"), KeyboardButton(text="🏷 Категории")],
            [KeyboardButton(text="⏰ Напоминание"), KeyboardButton(text="❓ Помощь")]
        ],
        resize_keyboard=True
    )


def back_keyboard(callback_data: str = "back_main") -> "InlineKeyboardMarkup":
    builder = InlineKeyboardBuilder()
    builder.button(text="◀️ Назад", callback_data=callback_data)
    return builder.as_markup()


def cancel_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="❌ Отмена")]],
        resize_keyboard=True
    )


def categories_keyboard(categories: List[str], with_cancel: bool = True) -> "InlineKeyboardMarkup":
    builder = InlineKeyboardBuilder()
    for cat in categories:
        builder.button(text=cat, callback_data=f"cat:{cat}")
    builder.adjust(2)
    if with_cancel:
        builder.button(text="❌ Отмена", callback_data="cancel_action")
        builder.adjust(2)
    return builder.as_markup()


# ==================== РОУТЕР ====================
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message):
    await add_user(
        message.from_user.id,
        message.from_user.username or "",
        message.from_user.full_name or ""
    )
    await message.answer(
        "👋 Привет! Я твой финансовый помощник.\n\n"
        "Я помогу тебе:\n"
        "• Записывать доходы и расходы\n"
        "• Видеть итоги и графики\n"
        "• Следить за обязательными платежами\n"
        "• Получать ежедневные напоминания\n\n"
        "Категории можно настраивать под себя.\n"
        "Время напоминания тоже меняется.",
        reply_markup=main_keyboard()
    )


@router.message(F.text == "❓ Помощь")
@router.message(Command("help"))
async def cmd_help(message: Message):
    text = (
        "📖 <b>Как пользоваться</b>\n\n"
        "<b>Доходы и расходы</b>\n"
        "• «➕ Доход» / «➖ Расход» → сумма → категория → описание\n\n"
        "<b>Отчёты</b>\n"
        "• «📊 Сегодня» — итог дня\n"
        "• «📅 Месяц» — итог месяца\n"
        "• «📋 История» — последние записи, редактирование и удаление\n"
        "• «📈 Графики» — круговая + столбчатая диаграммы\n\n"
        "<b>Обязательные платежи</b>\n"
        "• «📌 Платежи» — добавить / редактировать / отметить / удалить\n"
        "• «💰 Остаток» доступен внутри раздела\n\n"
        "<b>Настройки</b>\n"
        "• «🏷 Категории» — добавить или удалить свои категории\n"
        "• «⏰ Напоминание» — изменить время ежедневного напоминания\n\n"
        "По умолчанию напоминание приходит в 20:00."
    )
    await message.answer(text, parse_mode="HTML")


# ---------- Отмена любого действия ----------
@router.message(F.text.in_(["❌ Отмена", "Отмена", "отмена"]))
@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext):
    current = await state.get_state()
    if current is None:
        await message.answer("Нечего отменять.", reply_markup=main_keyboard())
        return
    await state.clear()
    await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())


@router.callback_query(F.data == "cancel_action")
async def cancel_action_callback(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
    await callback.answer()


# ---------- Добавление транзакции ----------
@router.message(F.text.in_(["➕ Доход", "➖ Расход"]))
async def start_add_transaction(message: Message, state: FSMContext):
    type_ = "income" if message.text == "➕ Доход" else "expense"
    await state.set_state(AddTransaction.waiting_for_amount)
    await state.update_data(type=type_)
    await message.answer(
        f"Введи сумму {'дохода' if type_ == 'income' else 'расхода'} (например: 1500 или 1500.50):\n\n"
        f"Или нажми «❌ Отмена», чтобы выйти.",
        reply_markup=cancel_keyboard()
    )


@router.message(AddTransaction.waiting_for_amount)
async def process_amount(message: Message, state: FSMContext):
    if message.text and message.text.strip().lower() in ("❌ отмена", "отмена"):
        await state.clear()
        await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
        return
    try:
        amount = float(message.text.replace(",", ".").replace(" ", ""))
        if amount <= 0:
            raise ValueError
    except ValueError:
        await message.answer(
            "⚠️ Введи корректную положительную сумму (например: 2500)\n"
            "Или нажми «❌ Отмена».",
            reply_markup=cancel_keyboard()
        )
        return

    await state.update_data(amount=amount)
    data = await state.get_data()
    cats = await get_categories(message.from_user.id, data["type"])
    
    if not cats:
        await message.answer(
            "У тебя нет категорий этого типа. Сначала добавь их через «🏷 Категории».",
            reply_markup=main_keyboard()
        )
        await state.clear()
        return
    
    await state.set_state(AddTransaction.waiting_for_category)
    await message.answer(
        "Выбери категорию:\n(или нажми «❌ Отмена»)",
        reply_markup=categories_keyboard(cats)
    )


@router.callback_query(AddTransaction.waiting_for_category, F.data.startswith("cat:"))
async def process_category(callback: CallbackQuery, state: FSMContext):
    category = callback.data.split(":", 1)[1]
    await state.update_data(category=category)
    await state.set_state(AddTransaction.waiting_for_description)
    await callback.message.edit_text(
        f"Категория: <b>{category}</b>\n\n"
        "Введи описание (или отправь «-» чтобы пропустить).\n"
        "Или нажми «❌ Отмена», чтобы выйти.",
        parse_mode="HTML"
    )
    await callback.message.answer("Жду описание:", reply_markup=cancel_keyboard())
    await callback.answer()


@router.message(AddTransaction.waiting_for_description)
async def process_description(message: Message, state: FSMContext):
    if message.text and message.text.strip().lower() in ("❌ отмена", "отмена"):
        await state.clear()
        await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
        return

    description = message.text if message.text != "-" else ""
    data = await state.get_data()
    
    await add_transaction(
        message.from_user.id,
        data["type"],
        data["amount"],
        data["category"],
        description
    )
    
    emoji = "🟢" if data["type"] == "income" else "🔴"
    type_text = "Доход" if data["type"] == "income" else "Расход"
    
    await message.answer(
        f"{emoji} <b>{type_text} записан!</b>\n\n"
        f"Сумма: <b>{data['amount']:,.2f} ₽</b>\n"
        f"Категория: {data['category']}\n"
        f"{'Описание: ' + description if description else ''}",
        parse_mode="HTML",
        reply_markup=main_keyboard()
    )
    await state.clear()


# ---------- Сегодня / Месяц ----------
@router.message(F.text == "📊 Сегодня")
@router.message(Command("today"))
async def cmd_today(message: Message):
    summary = await get_today_summary(message.from_user.id)
    text = (
        f"📊 <b>Итоги за сегодня</b>\n"
        f"({datetime.now(TIMEZONE).strftime('%d.%m.%Y')})\n\n"
        f"🟢 Доход:   <b>{summary['income']:,.2f} ₽</b>\n"
        f"🔴 Расход:  <b>{summary['expense']:,.2f} ₽</b>\n"
        f"{'➖' if summary['balance'] < 0 else '➕'} Разница: <b>{summary['balance']:,.2f} ₽</b>"
    )
    await message.answer(text, parse_mode="HTML")


@router.message(F.text == "📅 Месяц")
@router.message(Command("month"))
async def cmd_month(message: Message):
    summary = await get_month_summary(message.from_user.id)
    now = datetime.now(TIMEZONE)
    months_ru = {
        1: "январь", 2: "февраль", 3: "март", 4: "апрель",
        5: "май", 6: "июнь", 7: "июль", 8: "август",
        9: "сентябрь", 10: "октябрь", 11: "ноябрь", 12: "декабрь"
    }
    text = (
        f"📅 <b>Итоги за {months_ru[now.month]} {now.year}</b>\n\n"
        f"🟢 Доход:   <b>{summary['income']:,.2f} ₽</b>\n"
        f"🔴 Расход:  <b>{summary['expense']:,.2f} ₽</b>\n"
        f"{'➖' if summary['balance'] < 0 else '➕'} Разница: <b>{summary['balance']:,.2f} ₽</b>"
    )
    await message.answer(text, parse_mode="HTML")


# ---------- История и редактирование транзакций ----------
@router.message(F.text == "📋 История")
@router.message(Command("history"))
async def cmd_history(message: Message):
    txs = await get_recent_transactions(message.from_user.id, limit=12)
    if not txs:
        await message.answer("Пока нет ни одной записи.", reply_markup=main_keyboard())
        return

    text = "<b>📋 Последние записи:</b>\n\n"
    builder = InlineKeyboardBuilder()
    for tx in txs:
        emoji = "🟢" if tx["type"] == "income" else "🔴"
        sign = "+" if tx["type"] == "income" else "−"
        date_str = tx["created_at"][:10] if tx["created_at"] else ""
        desc = f" — {tx['description']}" if tx["description"] else ""
        line = f"{emoji} {sign}{tx['amount']:,.0f} ₽ · {tx['category']}{desc} ({date_str})"
        text += line + "\n"
        builder.button(
            text=f"{emoji} {sign}{tx['amount']:,.0f} · {tx['category']}",
            callback_data=f"tx:{tx['id']}"
        )
    builder.adjust(1)
    builder.button(text="◀️ Назад", callback_data="back_main")
    await message.answer(text, parse_mode="HTML", reply_markup=builder.as_markup())


@router.callback_query(F.data == "back_main")
async def back_to_main(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.answer("Главное меню:", reply_markup=main_keyboard())
    await callback.answer()


@router.callback_query(F.data.startswith("tx:"))
async def show_transaction_actions(callback: CallbackQuery):
    tx_id = int(callback.data.split(":")[1])
    tx = await get_transaction_by_id(callback.from_user.id, tx_id)
    if not tx:
        await callback.answer("Запись не найдена", show_alert=True)
        return

    emoji = "🟢" if tx["type"] == "income" else "🔴"
    type_text = "Доход" if tx["type"] == "income" else "Расход"
    text = (
        f"{emoji} <b>{type_text}</b>\n\n"
        f"Сумма: <b>{tx['amount']:,.2f} ₽</b>\n"
        f"Категория: {tx['category']}\n"
        f"Описание: {tx['description'] or '—'}\n"
        f"Дата: {tx['created_at'][:16].replace('T', ' ') if tx['created_at'] else '—'}"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="✏️ Редактировать", callback_data=f"edittx:{tx_id}")
    builder.button(text="🗑 Удалить", callback_data=f"deltx:{tx_id}")
    builder.button(text="◀️ Назад к истории", callback_data="back_history")
    builder.adjust(1)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data == "back_history")
async def back_to_history(callback: CallbackQuery):
    # Просто вызываем ту же логику, что и /history
    txs = await get_recent_transactions(callback.from_user.id, limit=12)
    if not txs:
        await callback.message.edit_text("Пока нет ни одной записи.")
        await callback.answer()
        return

    text = "<b>📋 Последние записи:</b>\n\n"
    builder = InlineKeyboardBuilder()
    for tx in txs:
        emoji = "🟢" if tx["type"] == "income" else "🔴"
        sign = "+" if tx["type"] == "income" else "−"
        date_str = tx["created_at"][:10] if tx["created_at"] else ""
        desc = f" — {tx['description']}" if tx["description"] else ""
        text += f"{emoji} {sign}{tx['amount']:,.0f} ₽ · {tx['category']}{desc} ({date_str})\n"
        builder.button(
            text=f"{emoji} {sign}{tx['amount']:,.0f} · {tx['category']}",
            callback_data=f"tx:{tx['id']}"
        )
    builder.adjust(1)
    builder.button(text="◀️ Назад", callback_data="back_main")
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("deltx:"))
async def process_delete_tx(callback: CallbackQuery):
    tx_id = int(callback.data.split(":")[1])
    success = await delete_transaction(callback.from_user.id, tx_id)
    if success:
        await callback.message.edit_text("🗑 Запись удалена.")
    else:
        await callback.answer("Не удалось удалить", show_alert=True)
    await callback.answer()


@router.callback_query(F.data.startswith("edittx:"))
async def start_edit_tx(callback: CallbackQuery, state: FSMContext):
    tx_id = int(callback.data.split(":")[1])
    tx = await get_transaction_by_id(callback.from_user.id, tx_id)
    if not tx:
        await callback.answer("Запись не найдена", show_alert=True)
        return

    await state.update_data(edit_tx_id=tx_id, edit_tx_type=tx["type"])
    await state.set_state(EditTransaction.waiting_for_field)

    builder = InlineKeyboardBuilder()
    builder.button(text="💰 Сумма", callback_data="edittxfield:amount")
    builder.button(text="🏷 Категория", callback_data="edittxfield:category")
    builder.button(text="📝 Описание", callback_data="edittxfield:description")
    builder.button(text="◀️ Назад", callback_data=f"tx:{tx_id}")
    builder.adjust(1)

    await callback.message.edit_text(
        f"Что изменить в записи?\n"
        f"Сейчас: <b>{tx['amount']:,.2f} ₽</b> · {tx['category']}",
        parse_mode="HTML",
        reply_markup=builder.as_markup()
    )
    await callback.answer()


@router.callback_query(EditTransaction.waiting_for_field, F.data.startswith("edittxfield:"))
async def process_edit_tx_field(callback: CallbackQuery, state: FSMContext):
    field = callback.data.split(":")[1]
    await state.update_data(edit_tx_field=field)

    if field == "category":
        data = await state.get_data()
        cats = await get_categories(callback.from_user.id, data["edit_tx_type"])
        if not cats:
            await callback.answer("Нет категорий", show_alert=True)
            return
        await state.set_state(EditTransaction.waiting_for_category)
        builder = InlineKeyboardBuilder()
        for cat in cats:
            builder.button(text=cat, callback_data=f"edittxcat:{cat}")
        builder.adjust(2)
        builder.button(text="◀️ Назад", callback_data=f"edittx:{data['edit_tx_id']}")
        await callback.message.edit_text("Выбери новую категорию:", reply_markup=builder.as_markup())
        await callback.answer()
        return

    await state.set_state(EditTransaction.waiting_for_value)
    prompts = {
        "amount": "Введи новую сумму:",
        "description": "Введи новое описание (или «-» чтобы очистить):"
    }
    await callback.message.answer(prompts.get(field, "Введи новое значение:"))
    await callback.answer()


@router.callback_query(EditTransaction.waiting_for_category, F.data.startswith("edittxcat:"))
async def process_edit_tx_category(callback: CallbackQuery, state: FSMContext):
    category = callback.data.split(":", 1)[1]
    data = await state.get_data()
    await update_transaction(callback.from_user.id, data["edit_tx_id"], category=category)
    await state.clear()
    await callback.message.edit_text(f"✅ Категория изменена на «{category}»")
    await callback.answer()


@router.message(EditTransaction.waiting_for_value)
async def process_edit_tx_value(message: Message, state: FSMContext):
    data = await state.get_data()
    field = data["edit_tx_field"]
    tx_id = data["edit_tx_id"]

    try:
        if field == "amount":
            amount = float(message.text.replace(",", ".").replace(" ", ""))
            if amount <= 0:
                raise ValueError
            await update_transaction(message.from_user.id, tx_id, amount=amount)
            await message.answer(f"✅ Сумма изменена на {amount:,.2f} ₽", reply_markup=main_keyboard())
        elif field == "description":
            desc = "" if message.text.strip() == "-" else message.text.strip()
            await update_transaction(message.from_user.id, tx_id, description=desc)
            await message.answer("✅ Описание обновлено", reply_markup=main_keyboard())
        await state.clear()
    except ValueError:
        await message.answer("⚠️ Введи корректную положительную сумму")


# ---------- Графики ----------
@router.message(F.text == "📈 Графики")
@router.message(Command("charts"))
async def cmd_charts(message: Message):
    await message.answer("⏳ Строю графики...")
    
    # Круговая диаграмма расходов за 30 дней
    expenses = await get_expenses_by_category(message.from_user.id, days=30)
    pie_bytes = create_pie_chart(expenses, "Расходы по категориям (30 дней)")
    pie_file = BufferedInputFile(pie_bytes, filename="expenses_pie.png")
    await message.answer_photo(pie_file, caption="📊 Расходы по категориям за последние 30 дней")
    
    # Столбчатая диаграмма за 14 дней
    daily = await get_daily_totals(message.from_user.id, days=14)
    bar_bytes = create_bar_chart(daily, "Доходы и расходы по дням (14 дней)")
    bar_file = BufferedInputFile(bar_bytes, filename="daily_bar.png")
    await message.answer_photo(bar_file, caption="📈 Динамика доходов и расходов за 14 дней")


# ---------- Обязательные платежи ----------
@router.message(F.text == "📌 Платежи")
@router.message(Command("fixed"))
async def cmd_fixed(message: Message):
    payments = await get_fixed_payments(message.from_user.id)
    
    if not payments:
        text = "У тебя пока нет обязательных платежей.\n\nХочешь добавить?"
    else:
        text = "<b>📌 Твои обязательные платежи:</b>\n\n"
        for p in payments:
            text += f"• <b>{p['name']}</b> — {p['amount']:,.2f} ₽ (до {p['day_of_month']}-го числа)\n"
    
    builder = InlineKeyboardBuilder()
    builder.button(text="➕ Добавить", callback_data="add_fixed")
    if payments:
        builder.button(text="✏️ Редактировать", callback_data="edit_fixed")
        builder.button(text="✅ Отметить оплаченным", callback_data="mark_paid")
        builder.button(text="💰 Остаток", callback_data="show_remaining")
        builder.button(text="🗑 Удалить", callback_data="delete_fixed")
    builder.button(text="◀️ Назад", callback_data="back_main")
    builder.adjust(1)
    
    await message.answer(text, parse_mode="HTML", reply_markup=builder.as_markup())


@router.callback_query(F.data == "show_remaining")
async def show_remaining_cb(callback: CallbackQuery):
    data = await get_remaining_fixed(callback.from_user.id)
    
    if data["total"] == 0:
        await callback.answer("Нет платежей", show_alert=True)
        return
    
    text = (
        f"💰 <b>Обязательные платежи в этом месяце</b>\n\n"
        f"Всего к оплате:     <b>{data['total']:,.2f} ₽</b>\n"
        f"Уже оплачено:       <b>{data['paid']:,.2f} ₽</b>\n"
        f"Ещё осталось:       <b>{data['remaining']:,.2f} ₽</b>\n"
    )
    
    if data["remaining_list"]:
        text += "\n<b>Неоплаченные:</b>\n"
        for p in data["remaining_list"]:
            status = "⚠️" if p["day_of_month"] <= data["current_day"] else "⏳"
            text += f"{status} {p['name']} — {p['amount']:,.2f} ₽ (до {p['day_of_month']}-го)\n"
    
    await callback.message.answer(text, parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data == "add_fixed")
async def start_add_fixed(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AddFixed.waiting_for_name)
    await callback.message.answer(
        "Введи название платежа (например: Аренда, Интернет, Кредит):\n"
        "Или «❌ Отмена» для выхода.",
        reply_markup=cancel_keyboard()
    )
    await callback.answer()


@router.message(AddFixed.waiting_for_name)
async def process_fixed_name(message: Message, state: FSMContext):
    if message.text and message.text.strip().lower() in ("❌ отмена", "отмена"):
        await state.clear()
        await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
        return
    await state.update_data(name=message.text.strip())
    await state.set_state(AddFixed.waiting_for_amount)
    await message.answer("Введи сумму платежа:\nИли «❌ Отмена».", reply_markup=cancel_keyboard())


@router.message(AddFixed.waiting_for_amount)
async def process_fixed_amount(message: Message, state: FSMContext):
    if message.text and message.text.strip().lower() in ("❌ отмена", "отмена"):
        await state.clear()
        await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
        return
    try:
        amount = float(message.text.replace(",", ".").replace(" ", ""))
        if amount <= 0:
            raise ValueError
    except ValueError:
        await message.answer("⚠️ Введи корректную сумму\nИли «❌ Отмена».", reply_markup=cancel_keyboard())
        return
    await state.update_data(amount=amount)
    await state.set_state(AddFixed.waiting_for_day)
    await message.answer(
        "Введи число месяца, до которого нужно оплатить (1–31):\nИли «❌ Отмена».",
        reply_markup=cancel_keyboard()
    )


@router.message(AddFixed.waiting_for_day)
async def process_fixed_day(message: Message, state: FSMContext):
    if message.text and message.text.strip().lower() in ("❌ отмена", "отмена"):
        await state.clear()
        await message.answer("❌ Действие отменено.", reply_markup=main_keyboard())
        return
    try:
        day = int(message.text)
        if not 1 <= day <= 31:
            raise ValueError
    except ValueError:
        await message.answer("⚠️ Введи число от 1 до 31\nИли «❌ Отмена».", reply_markup=cancel_keyboard())
        return
    
    data = await state.get_data()
    await add_fixed_payment(message.from_user.id, data["name"], data["amount"], day)
    
    await message.answer(
        f"✅ Платёж добавлен!\n\n"
        f"<b>{data['name']}</b> — {data['amount']:,.2f} ₽\n"
        f"Оплачивать до {day}-го числа каждого месяца.",
        parse_mode="HTML",
        reply_markup=main_keyboard()
    )
    await state.clear()


@router.callback_query(F.data == "mark_paid")
async def choose_mark_paid(callback: CallbackQuery):
    payments = await get_fixed_payments(callback.from_user.id)
    remaining = await get_remaining_fixed(callback.from_user.id)
    remaining_ids = {p["id"] for p in remaining["remaining_list"]}
    
    unpaid = [p for p in payments if p["id"] in remaining_ids]
    
    if not unpaid:
        await callback.answer("Все платежи уже отмечены как оплаченные в этом месяце!", show_alert=True)
        return
    
    builder = InlineKeyboardBuilder()
    for p in unpaid:
        builder.button(
            text=f"{p['name']} ({p['amount']:,.0f} ₽)",
            callback_data=f"pay:{p['id']}"
        )
    builder.adjust(1)
    await callback.message.answer("Выбери платёж, который ты уже оплатил:", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("pay:"))
async def process_mark_paid(callback: CallbackQuery):
    fixed_id = int(callback.data.split(":")[1])
    success = await mark_fixed_paid(callback.from_user.id, fixed_id)
    if success:
        await callback.message.edit_text("✅ Платёж отмечен как оплаченный!")
    else:
        await callback.answer("Этот платёж уже был отмечен ранее.", show_alert=True)
    await callback.answer()


@router.callback_query(F.data == "delete_fixed")
async def choose_delete_fixed(callback: CallbackQuery):
    payments = await get_fixed_payments(callback.from_user.id)
    if not payments:
        await callback.answer("Нет платежей для удаления", show_alert=True)
        return
    
    builder = InlineKeyboardBuilder()
    for p in payments:
        builder.button(
            text=f"🗑 {p['name']} ({p['amount']:,.0f} ₽)",
            callback_data=f"delfixed:{p['id']}"
        )
    builder.adjust(1)
    await callback.message.answer("Выбери платёж для удаления:", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("delfixed:"))
async def process_delete_fixed(callback: CallbackQuery):
    fixed_id = int(callback.data.split(":")[1])
    await delete_fixed(callback.from_user.id, fixed_id)
    await callback.message.edit_text("🗑 Платёж удалён.")
    await callback.answer()


# ---------- Редактирование платежей ----------
@router.callback_query(F.data == "edit_fixed")
async def choose_edit_fixed(callback: CallbackQuery):
    payments = await get_fixed_payments(callback.from_user.id)
    if not payments:
        await callback.answer("Нет платежей для редактирования", show_alert=True)
        return

    builder = InlineKeyboardBuilder()
    for p in payments:
        builder.button(
            text=f"✏️ {p['name']} ({p['amount']:,.0f} ₽)",
            callback_data=f"editfix:{p['id']}"
        )
    builder.adjust(1)
    await callback.message.answer("Выбери платёж для редактирования:", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("editfix:"))
async def choose_edit_field(callback: CallbackQuery, state: FSMContext):
    fixed_id = int(callback.data.split(":")[1])
    payment = await get_fixed_by_id(callback.from_user.id, fixed_id)
    if not payment:
        await callback.answer("Платёж не найден", show_alert=True)
        return

    await state.update_data(edit_fixed_id=fixed_id)
    await state.set_state(EditFixed.waiting_for_field)

    text = (
        f"Редактирование: <b>{payment['name']}</b>\n"
        f"Сумма: {payment['amount']:,.2f} ₽\n"
        f"День: {payment['day_of_month']}\n\n"
        "Что хочешь изменить?"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="📝 Название", callback_data="editfield:name")
    builder.button(text="💰 Сумма", callback_data="editfield:amount")
    builder.button(text="📅 День месяца", callback_data="editfield:day")
    builder.adjust(1)

    await callback.message.answer(text, parse_mode="HTML", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(EditFixed.waiting_for_field, F.data.startswith("editfield:"))
async def process_edit_field(callback: CallbackQuery, state: FSMContext):
    field = callback.data.split(":")[1]
    await state.update_data(edit_field=field)
    await state.set_state(EditFixed.waiting_for_value)

    prompts = {
        "name": "Введи новое название платежа:",
        "amount": "Введи новую сумму:",
        "day": "Введи новый день месяца (1–31):"
    }
    await callback.message.answer(prompts[field])
    await callback.answer()


@router.message(EditFixed.waiting_for_value)
async def process_edit_value(message: Message, state: FSMContext):
    data = await state.get_data()
    fixed_id = data["edit_fixed_id"]
    field = data["edit_field"]

    try:
        if field == "name":
            value = message.text.strip()
            if not value or len(value) > 60:
                await message.answer("⚠️ Название должно быть от 1 до 60 символов")
                return
            await update_fixed_payment(message.from_user.id, fixed_id, name=value)
            success_text = f"✅ Название изменено на «{value}»"

        elif field == "amount":
            amount = float(message.text.replace(",", ".").replace(" ", ""))
            if amount <= 0:
                raise ValueError
            await update_fixed_payment(message.from_user.id, fixed_id, amount=amount)
            success_text = f"✅ Сумма изменена на {amount:,.2f} ₽"

        elif field == "day":
            day = int(message.text)
            if not 1 <= day <= 31:
                raise ValueError
            await update_fixed_payment(message.from_user.id, fixed_id, day=day)
            success_text = f"✅ День изменён на {day}-е число"

        else:
            await message.answer("Неизвестное поле")
            await state.clear()
            return

        await message.answer(success_text, reply_markup=main_keyboard())
        await state.clear()

    except ValueError:
        if field == "amount":
            await message.answer("⚠️ Введи корректную положительную сумму")
        else:
            await message.answer("⚠️ Введи число от 1 до 31")


# ---------- Категории ----------
@router.message(F.text == "🏷 Категории")
@router.message(Command("categories"))
async def cmd_categories(message: Message):
    income_cats = await get_categories(message.from_user.id, "income")
    expense_cats = await get_categories(message.from_user.id, "expense")
    
    text = (
        "<b>🏷 Твои категории</b>\n\n"
        f"<b>Доходы:</b>\n{', '.join(income_cats) if income_cats else '—'}\n\n"
        f"<b>Расходы:</b>\n{', '.join(expense_cats) if expense_cats else '—'}"
    )
    
    builder = InlineKeyboardBuilder()
    builder.button(text="➕ Добавить категорию", callback_data="add_cat")
    builder.button(text="🗑 Удалить категорию", callback_data="del_cat")
    builder.button(text="◀️ Назад", callback_data="back_main")
    builder.adjust(1)
    
    await message.answer(text, parse_mode="HTML", reply_markup=builder.as_markup())


@router.callback_query(F.data == "add_cat")
async def start_add_category(callback: CallbackQuery, state: FSMContext):
    builder = InlineKeyboardBuilder()
    builder.button(text="🟢 Доход", callback_data="cattype:income")
    builder.button(text="🔴 Расход", callback_data="cattype:expense")
    await callback.message.answer("Для какого типа добавить категорию?", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("cattype:"))
async def process_cat_type(callback: CallbackQuery, state: FSMContext):
    type_ = callback.data.split(":")[1]
    await state.set_state(ManageCategory.waiting_for_name)
    await state.update_data(cat_type=type_)
    await callback.message.answer(f"Введи название новой категории ({'доход' if type_ == 'income' else 'расход'}):")
    await callback.answer()


@router.message(ManageCategory.waiting_for_name)
async def process_new_category_name(message: Message, state: FSMContext):
    name = message.text.strip()
    if not name or len(name) > 40:
        await message.answer("⚠️ Название должно быть от 1 до 40 символов")
        return
    
    data = await state.get_data()
    success = await add_category(message.from_user.id, data["cat_type"], name)
    
    if success:
        await message.answer(
            f"✅ Категория «{name}» добавлена!",
            reply_markup=main_keyboard()
        )
    else:
        await message.answer(
            f"⚠️ Такая категория уже существует.",
            reply_markup=main_keyboard()
        )
    await state.clear()


@router.callback_query(F.data == "del_cat")
async def start_delete_category(callback: CallbackQuery):
    builder = InlineKeyboardBuilder()
    builder.button(text="🟢 Из доходов", callback_data="delcattype:income")
    builder.button(text="🔴 Из расходов", callback_data="delcattype:expense")
    await callback.message.answer("Из какого типа удалить категорию?", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("delcattype:"))
async def choose_category_to_delete(callback: CallbackQuery):
    type_ = callback.data.split(":")[1]
    cats = await get_categories(callback.from_user.id, type_)
    
    if not cats:
        await callback.answer("Нет категорий для удаления", show_alert=True)
        return
    
    builder = InlineKeyboardBuilder()
    for cat in cats:
        builder.button(text=f"🗑 {cat}", callback_data=f"delcat:{type_}:{cat}")
    builder.adjust(1)
    await callback.message.answer("Выбери категорию для удаления:", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("delcat:"))
async def process_delete_category(callback: CallbackQuery):
    parts = callback.data.split(":", 2)
    type_ = parts[1]
    name = parts[2]
    await delete_category(callback.from_user.id, type_, name)
    await callback.message.edit_text(f"🗑 Категория «{name}» удалена.")
    await callback.answer()


# ---------- Напоминание ----------
@router.message(F.text == "⏰ Напоминание")
@router.message(Command("reminder"))
async def cmd_reminder(message: Message):
    hour, minute, enabled = await get_user_reminder(message.from_user.id)
    status = "включено" if enabled else "выключено"
    
    text = (
        f"⏰ <b>Ежедневное напоминание</b>\n\n"
        f"Статус: <b>{status}</b>\n"
        f"Время: <b>{hour:02d}:{minute:02d}</b> (МСК)\n\n"
        "Можешь изменить время или включить/выключить."
    )
    
    builder = InlineKeyboardBuilder()
    builder.button(text="🕒 Изменить время", callback_data="set_time")
    if enabled:
        builder.button(text="🔇 Выключить", callback_data="toggle_rem:0")
    else:
        builder.button(text="🔔 Включить", callback_data="toggle_rem:1")
    builder.button(text="◀️ Назад", callback_data="back_main")
    builder.adjust(1)
    
    await message.answer(text, parse_mode="HTML", reply_markup=builder.as_markup())


@router.callback_query(F.data == "set_time")
async def start_set_time(callback: CallbackQuery, state: FSMContext):
    await state.set_state(SetReminder.waiting_for_time)
    await callback.message.answer(
        "Введи новое время в формате <b>ЧЧ:ММ</b>\n"
        "Например: <code>21:30</code> или <code>09:00</code>",
        parse_mode="HTML"
    )
    await callback.answer()


@router.message(SetReminder.waiting_for_time)
async def process_new_time(message: Message, state: FSMContext):
    try:
        parts = message.text.strip().split(":")
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError
    except (ValueError, IndexError):
        await message.answer("⚠️ Неверный формат. Введи время как <code>20:00</code>", parse_mode="HTML")
        return
    
    await set_user_reminder(message.from_user.id, hour, minute)
    await message.answer(
        f"✅ Время напоминания изменено на <b>{hour:02d}:{minute:02d}</b>",
        parse_mode="HTML",
        reply_markup=main_keyboard()
    )
    await state.clear()


@router.callback_query(F.data.startswith("toggle_rem:"))
async def process_toggle_reminder(callback: CallbackQuery):
    enabled = callback.data.split(":")[1] == "1"
    await toggle_reminder(callback.from_user.id, enabled)
    status = "включено" if enabled else "выключено"
    await callback.message.edit_text(f"🔔 Напоминание теперь <b>{status}</b>.", parse_mode="HTML")
    await callback.answer()


# ---------- Ежедневное напоминание (проверка каждую минуту) ----------
async def check_and_send_reminders(bot: Bot):
    now = datetime.now(TIMEZONE)
    users = await get_users_for_reminder(now.hour, now.minute)
    
    for user_id in users:
        try:
            summary = await get_today_summary(user_id)
            remaining = await get_remaining_fixed(user_id)
            
            text = (
                "🌙 <b>Вечерний чек-ин</b>\n\n"
                "Не забудь записать сегодняшние траты и доходы!\n\n"
                f"📊 Сегодня пока:\n"
                f"🟢 Доход:  {summary['income']:,.2f} ₽\n"
                f"🔴 Расход: {summary['expense']:,.2f} ₽\n"
            )
            
            if remaining["total"] > 0:
                text += (
                    f"\n💰 По обязательным платежам осталось:\n"
                    f"<b>{remaining['remaining']:,.2f} ₽</b> из {remaining['total']:,.2f} ₽"
                )
            
            text += "\n\nИспользуй кнопки «➕ Доход» / «➖ Расход»."
            
            await bot.send_message(user_id, text, parse_mode="HTML", reply_markup=main_keyboard())
        except Exception as e:
            logger.error(f"Не удалось отправить напоминание {user_id}: {e}")


# ==================== ЗАПУСК ====================
async def main():
    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN не найден! Создай файл .env и укажи BOT_TOKEN=твой_токен")

    await init_db()
    
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    
    # Планировщик: каждую минуту проверяем, кому пора слать напоминание
    scheduler = AsyncIOScheduler(timezone=TIMEZONE)
    scheduler.add_job(
        check_and_send_reminders,
        CronTrigger(minute="*", timezone=TIMEZONE),
        args=[bot],
        id="reminder_checker"
    )
    scheduler.start()
    
    logger.info("Бот запущен!")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
