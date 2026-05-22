"""
channel_trade_bot.py
--------------------
Reads messages from Booming Bulls Academy Telegram channel,
uses Groq AI to interpret trade signals, executes on Hyperliquid,
and sends you notifications via your Telegram bot.

KEY IMPROVEMENT: Message Accumulator
    Booming Bulls sends signals across multiple messages over 1-3 minutes.
    e.g: "Planning Long in Dow Jones" → chart image → "Buy on new high" → "Activated"
    The bot now groups messages within a 3-minute window and passes the
    full context to Groq AI, so it can piece together the full signal.

Position Sizing: Fixed % Risk per trade
    Lot Size = (Account Balance x Risk%) / SL Distance
    Falls back to fixed SIGNAL_TRADE_SIZE_USD if no SL in signal.

Usage:
    python3 channel_trade_bot.py
"""

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
from collections import deque
from datetime import datetime, timedelta

from dotenv import load_dotenv
from groq import Groq
from telethon import TelegramClient, events

load_dotenv()

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("channel_trade_bot.log"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)

# ── Config from .env ───────────────────────────────────────────────────────────
TELEGRAM_API_ID     = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH   = os.getenv("TELEGRAM_API_HASH", "")
TELEGRAM_BOT_TOKEN  = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID    = os.getenv("TELEGRAM_CHAT_ID", "")
TELEGRAM_CHANNEL    = os.getenv("TELEGRAM_CHANNEL", "boomingbullscompany")
GROQ_API_KEY        = os.getenv("GROQ_API_KEY") or os.getenv("ANTHROPIC_API_KEY", "")
HL_PRIVATE_KEY      = os.getenv("HYPERLIQUID_PRIVATE_KEY", "")

# Position sizing config
RISK_PER_TRADE_PCT  = float(os.getenv("RISK_PER_TRADE_PCT", "5"))
FALLBACK_TRADE_USD  = float(os.getenv("SIGNAL_TRADE_SIZE_USD", "10"))
MAX_TRADE_USD       = float(os.getenv("MAX_TRADE_USD", "50"))
MAX_LEVERAGE        = int(os.getenv("SIGNAL_MAX_LEVERAGE", "3"))
REQUIRE_SL          = os.getenv("REQUIRE_SL", "false").lower() == "true"
TEST_FIXED_LOT_SIZE  = float(os.getenv("TEST_FIXED_LOT_SIZE", "0.01"))

# ── Message Accumulator Config ─────────────────────────────────────────────────
# How long to wait (seconds) after preparation/setup messages before processing
ACCUMULATOR_WAIT_SEC = int(os.getenv("ACCUMULATOR_WAIT_SEC", "180"))   # 3 minutes
# Strong activation messages are processed quickly so later target/exit updates
# do not get mixed into the entry decision.
ACTIVATION_PROCESS_DELAY_SEC = int(os.getenv("ACTIVATION_PROCESS_DELAY_SEC", "10"))
# If the channel sends only "Buy Now"/"Sell Now" first, wait a little longer
# for the chart image that usually carries the asset/levels.
TEXT_ONLY_ACTIVATION_DELAY_SEC = int(os.getenv("TEXT_ONLY_ACTIVATION_DELAY_SEC", "60"))
# How long (seconds) a message stays in the recent-context window
CONTEXT_WINDOW_SEC   = int(os.getenv("CONTEXT_WINDOW_SEC", "600"))     # 10 minutes
PENDING_SIGNAL_TTL_SEC = int(os.getenv("PENDING_SIGNAL_TTL_SEC", "1800"))  # 30 min

# ── Image OCR / Vision Config ──────────────────────────────────────────────────
ENABLE_IMAGE_VISION = os.getenv("ENABLE_IMAGE_VISION", "true").lower() == "true"
GROQ_VISION_MODEL = os.getenv(
    "GROQ_VISION_MODEL",
    "meta-llama/llama-4-scout-17b-16e-instruct",
)
MAX_IMAGE_BYTES = int(os.getenv("MAX_IMAGE_BYTES", "3500000"))

# ── Groq client ────────────────────────────────────────────────────────────────
groq_client = Groq(api_key=GROQ_API_KEY)

# ── Hyperliquid setup ──────────────────────────────────────────────────────────
try:
    from hyperliquid.exchange import Exchange
    from hyperliquid.info import Info
    from eth_account import Account
    account     = Account.from_key(HL_PRIVATE_KEY)
    HL_BASE_URL = os.getenv("HYPERLIQUID_BASE_URL", "https://api.hyperliquid.xyz")
    hl_info     = Info(base_url=HL_BASE_URL, skip_ws=True)
    hl_exchange = Exchange(account, base_url=HL_BASE_URL)
    log.info("Hyperliquid connected: %s", account.address)
except Exception as e:
    log.error("Hyperliquid init failed: %s", e)
    hl_exchange = None
    hl_info     = None


def ensure_hyperliquid_connected() -> bool:
    """Reconnect Hyperliquid after a startup/network failure."""
    global account, HL_BASE_URL, hl_info, hl_exchange
    if hl_exchange and hl_info:
        return True
    try:
        from hyperliquid.exchange import Exchange
        from hyperliquid.info import Info
        from eth_account import Account

        account = Account.from_key(HL_PRIVATE_KEY)
        HL_BASE_URL = os.getenv("HYPERLIQUID_BASE_URL", "https://api.hyperliquid.xyz")
        hl_info = Info(base_url=HL_BASE_URL, skip_ws=True)
        hl_exchange = Exchange(account, base_url=HL_BASE_URL)
        log.info("Hyperliquid reconnected: %s", account.address)
        return True
    except Exception as e:
        log.error("Hyperliquid reconnect failed: %s", e)
        hl_exchange = None
        hl_info = None
        return False

# ── Supported Assets on Hyperliquid ───────────────────────────────────────────
SUPPORTED_ASSETS = [
    # Crypto
    "BTC", "ETH", "SOL", "BNB", "AVAX", "MATIC", "LINK",
    "ARB", "OP", "SUI", "APT", "DOGE", "XRP", "ADA",
    "HYPE", "PEPE", "WIF", "BONK", "JTO", "PYTH",
    # Commodities / mapped aliases seen in the channel
    "GOLD", "SILVER", "WTIOIL", "NATGAS", "PLATINUM",
    # Indices
    "US30", "USTEC", "SPX",
    # Forex
    "EURUSD", "GBPUSD", "USDJPY", "USDCHF", "USDCAD"
]

# ── Asset name aliases → Hyperliquid symbol ────────────────────────────────────
# Booming Bulls often says "Dow Jones", "Gold", "Nasdaq" in plain English
ASSET_ALIASES = {
    # Indices
    "DOW JONES": "US30", "DOW": "US30", "DJI": "US30", "US30": "US30",
    "NASDAQ": "USTEC", "NAS100": "USTEC", "USTEC": "USTEC", "NDX": "USTEC",
    "S&P": "SPX", "S&P500": "SPX", "SPX": "SPX", "SP500": "SPX",
    # Commodities
    "GOLD": "GOLD", "XAUUSD": "GOLD", "XAU": "GOLD",
    "SILVER": "SILVER", "XAGUSD": "SILVER", "XAG": "SILVER",
    "OIL": "WTIOIL", "CRUDE": "WTIOIL", "WTI": "WTIOIL", "CRUDE OIL": "WTIOIL",
    "USOIL": "WTIOIL", "XTIUSD": "WTIOIL", "LIGHT CRUDE OIL": "WTIOIL",
    # Crypto
    "BITCOIN": "BTC", "ETHEREUM": "ETH", "SOLANA": "SOL",
}


# ══════════════════════════════════════════════════════════════════════════════
#  MESSAGE ACCUMULATOR
#  Collects messages in a rolling buffer. When a "trigger" message arrives
#  (buy/sell/activated/entry), it waits ACCUMULATOR_WAIT_SEC then fires a
#  batch analysis of all messages collected in that window.
# ══════════════════════════════════════════════════════════════════════════════

class MessageAccumulator:
    def __init__(self):
        # deque of {"text": str, "time": datetime}
        self.buffer: deque = deque()
        # Currently scheduled processing task
        self._pending_task: asyncio.Task | None = None
        self._pending_delay_sec: int | None = None
        # Track signals we've already processed to avoid duplicates
        self._last_processed_signal_id: str = ""

    def add_message(self, text: str):
        """Add a new message to the buffer."""
        now = datetime.now()
        self.buffer.append({"text": text, "time": now})
        # Remove messages older than CONTEXT_WINDOW_SEC
        cutoff = now - timedelta(seconds=CONTEXT_WINDOW_SEC)
        while self.buffer and self.buffer[0]["time"] < cutoff:
            self.buffer.popleft()
        log.info("Buffer now has %d message(s)", len(self.buffer))

    def get_combined_context(self) -> str:
        """Return all buffered messages as a single combined context string."""
        lines = []
        for i, msg in enumerate(self.buffer, 1):
            lines.append(f"[Msg {i} @ {msg['time'].strftime('%H:%M:%S')}]: {msg['text']}")
        return "\n".join(lines)

    def is_trigger_message(self, text: str) -> bool:
        """
        Check if a message should start the accumulator timer.
        Triggers are messages that suggest a trade is being set up.
        """
        text_lower = text.lower()
        trigger_keywords = [
            "buy", "sell", "long", "short", "entry", "planning",
            "activated", "signal", "trade", "above the line", "below the line",
            "breakout", "breakdown", "target", "sl", "stop loss"
        ]
        return any(kw in text_lower for kw in trigger_keywords)

    def schedule_processing(self, callback, delay_sec: int | None = None):
        """
        Cancel any existing timer and start a new one.
        This means every new message resets the wait window,
        so we always wait for the full burst to complete.
        """
        wait_sec = ACCUMULATOR_WAIT_SEC if delay_sec is None else delay_sec

        if self._pending_task and not self._pending_task.done():
            if self._pending_delay_sec is not None and wait_sec > self._pending_delay_sec:
                log.info("Keeping earlier accumulator timer already scheduled")
                return
            self._pending_task.cancel()
            log.info("Accumulator timer reset — new message arrived")

        self._pending_delay_sec = wait_sec
        self._pending_task = asyncio.create_task(
            self._delayed_process(callback, delay_sec)
        )

    async def _delayed_process(self, callback, delay_sec: int | None = None):
        """Wait, then fire the callback with the combined context."""
        wait_sec = ACCUMULATOR_WAIT_SEC if delay_sec is None else delay_sec
        log.info("Accumulator waiting %ds before processing...", wait_sec)
        await asyncio.sleep(wait_sec)
        context = self.get_combined_context()
        if context:
            log.info("Accumulator firing with %d messages", len(self.buffer))
            await callback(context)
            # Clear buffer after processing so we don't re-process same messages
            self.buffer.clear()
        self._pending_delay_sec = None


# Global accumulator instance
accumulator = MessageAccumulator()


# ══════════════════════════════════════════════════════════════════════════════
#  CHANNEL STATE MACHINE
#  Booming Bulls usually sends preparation first, then a separate activation.
#  Preparation messages must never execute a trade by themselves.
# ══════════════════════════════════════════════════════════════════════════════

PREPARATION_RE = re.compile(
    r"\b(planning|watching|confirming|waiting|going long|going short|"
    r"buy on new high|sell on new low|re-entry|might come|tracking)\b",
    re.IGNORECASE,
)
ACTIVATION_RE = re.compile(
    r"\b(activated|active|buy now|sell now)\b|(?:^|:\s*)(buy|sell)\s*[!.]?\s*$",
    re.IGNORECASE | re.MULTILINE,
)
IGNORED_CHATTER_RE = re.compile(
    r"\b(reminder|be ready|let'?s go+|lets go+|yes|ye dekho)\b",
    re.IGNORECASE,
)
RISK_FREE_RE = re.compile(
    r"\b(risk free|move sl|breakeven|break even|break-even)\b",
    re.IGNORECASE,
)
TARGET_RE = re.compile(
    r"\b(first target|target 1|target hit|final tp|all targets|"
    r"targets smashed|tp hit|book profit|book profits)\b",
    re.IGNORECASE,
)
EXIT_RE = re.compile(
    r"\b(exit|out|close|trailing sl hit|sl hit|stop loss hit)\b",
    re.IGNORECASE,
)
RESULT_SCREEN_RE = re.compile(
    r"\b(withdraw|withdrawal|deposit|profit split|eligible profit|prop firm|"
    r"account trends|balance|equity|commission|swap|history|trade taken in prop firm|"
    r"maintained gold status|gaming laptop|giveaway)\b",
    re.IGNORECASE,
)
ASSET_DIRECTION_RE = re.compile(
    r"\b("
    r"gold|silver|usoil|oil|crude|btc|bitcoin|eth|ethereum|sol|solana|"
    r"dow(?:\s+jones)?|us30|nasdaq|nas100|ustec|spx|s&p|xau(?:usd)?|xag(?:usd)?"
    r")\s+(long|short)\b",
    re.IGNORECASE,
)


class SignalState:
    def __init__(self):
        self.pending: dict | None = None
        self.active: dict | None = None
        self.last_executed_signal_id = ""

    def cleanup(self):
        if not self.pending:
            return
        age = datetime.now() - self.pending["created_at"]
        if age.total_seconds() > PENDING_SIGNAL_TTL_SEC:
            log.info("Pending signal expired: %s", self.pending.get("summary"))
            self.pending = None

    def store_pending(self, signal: dict, context: str):
        asset = signal.get("asset")
        action = signal.get("action")
        self.pending = {
            "signal": signal,
            "context": context,
            "created_at": datetime.now(),
            "summary": f"{asset or 'Unknown'} {action or 'unknown'}",
        }
        log.info("Stored pending signal: %s", self.pending["summary"])

    def build_activation_context(self, current_context: str) -> str:
        self.cleanup()
        if not self.pending:
            return current_context
        return (
            "Previous pending setup:\n"
            f"{self.pending['context']}\n\n"
            "Latest activation/update messages:\n"
            f"{current_context}"
        )

    def mark_executed(self, signal: dict, context: str) -> bool:
        raw = "|".join(
            [
                str(signal.get("asset") or ""),
                str(signal.get("action") or ""),
                " ".join(context.lower().split())[:500],
            ]
        )
        signal_id = hashlib.sha256(raw.encode()).hexdigest()
        if signal_id == self.last_executed_signal_id:
            return False
        self.last_executed_signal_id = signal_id
        self.active = {
            "signal": signal,
            "context": context,
            "created_at": datetime.now(),
        }
        self.pending = None
        return True


signal_state = SignalState()


def classify_channel_stage(context: str) -> str:
    text = context.lower()
    if "stage=update" in text:
        return "target"
    if EXIT_RE.search(text):
        return "exit"
    if RISK_FREE_RE.search(text):
        return "risk_free"
    if TARGET_RE.search(text):
        return "target"
    if "stage=activation" in text:
        return "activation"
    if "stage=preparation" in text:
        return "preparation"
    if ACTIVATION_RE.search(text):
        return "activation"
    if ASSET_DIRECTION_RE.search(text):
        return "preparation"
    if PREPARATION_RE.search(text):
        return "preparation"
    return "neutral"


def analyze_chart_image(image_bytes: bytes, mime_type: str = "image/jpeg") -> dict:
    """
    Use Groq vision as OCR/chart understanding for Telegram images.
    This is deliberately conservative: unclear levels must be returned as null.
    """
    if not ENABLE_IMAGE_VISION:
        return {"useful": False, "reason": "Image vision disabled"}
    if not image_bytes:
        return {"useful": False, "reason": "Empty image"}
    if len(image_bytes) > MAX_IMAGE_BYTES:
        return {
            "useful": False,
            "reason": f"Image too large for configured limit: {len(image_bytes)} bytes",
        }

    encoded = base64.b64encode(image_bytes).decode("utf-8")
    prompt = """Analyze this Telegram trading chart/screenshot.

Extract only visible, reliable information. If a value is not clearly visible,
return null. Do not guess.

Return JSON with exactly these keys:
{
  "useful": true or false,
  "observed_text": "all readable text from the image, or empty string",
  "asset": "GOLD, BTC, US30, USTEC, SPX etc. or null",
  "action": "buy or sell or null",
  "entry": numeric entry price or null,
  "sl": numeric stop-loss price or null,
  "tp1": numeric first target or null,
  "tp2": numeric second target or null,
  "stage": "preparation, activation, update, neutral, or null",
  "confidence": "high, medium, or low",
  "reason": "short explanation"
}

Rules:
- If the image contains a TradingView long/short position tool:
  - Long setup: green rectangle is above entry and red rectangle is below entry.
    Entry is the horizontal boundary between green/red, SL is the bottom edge
    of the red rectangle, and TP is the top edge of the green rectangle.
  - Short setup: red rectangle is above entry and green rectangle is below entry.
    Entry is the horizontal boundary between red/green, SL is the top edge
    of the red rectangle, and TP is the bottom edge of the green rectangle.
  - Use the numeric price labels on the right axis aligned with those horizontal
    rectangle edges. These count as visible numeric levels.
- SL must be a numeric price visible in the image or clearly inferable from a
  TradingView position tool edge with a readable price label. Phrases like
  "recent high" without a visible numeric level are not enough.
- Prefer null over guessing.
- If the image is only a chart without readable levels, set useful=false.
"""
    try:
        response = groq_client.chat.completions.create(
            model=GROQ_VISION_MODEL,
            max_tokens=700,
            response_format={"type": "json_object"},
            messages=[
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": prompt},
                        {
                            "type": "image_url",
                            "image_url": {
                                "url": f"data:{mime_type};base64,{encoded}",
                            },
                        },
                    ],
                }
            ],
        )
        raw = response.choices[0].message.content or "{}"
        result = json.loads(raw.strip())
        if result.get("asset"):
            result["asset"] = resolve_asset(result["asset"])
        return result
    except Exception as e:
        log.error("Image vision error: %s", e)
        return {"useful": False, "reason": str(e)}


def format_image_analysis(result: dict) -> str:
    if not result.get("useful") and not any(
        result.get(key)
        for key in ("observed_text", "asset", "action", "entry", "sl", "tp1", "tp2")
    ):
        return ""

    fields = [
        "Image analysis:",
        f"observed_text={result.get('observed_text') or ''}",
        f"asset={result.get('asset') or 'null'}",
        f"action={result.get('action') or 'null'}",
        f"entry={result.get('entry') or 'null'}",
        f"sl={result.get('sl') or 'null'}",
        f"tp1={result.get('tp1') or 'null'}",
        f"tp2={result.get('tp2') or 'null'}",
        f"stage={result.get('stage') or 'null'}",
        f"confidence={result.get('confidence') or 'low'}",
        f"reason={result.get('reason') or ''}",
    ]
    return " | ".join(fields)


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def get_account_balance() -> float:
    """Fetch current USDC balance from Hyperliquid (perps + spot)."""
    try:
        # Try perps balance first
        state   = hl_info.user_state(account.address)
        balance = float(state.get("marginSummary", {}).get("accountValue", 0))
        # If perps is empty, check spot USDC balance
        if balance == 0:
            spot = hl_info.spot_user_state(account.address)
            for b in spot.get("balances", []):
                if b["coin"] == "USDC":
                    balance = float(b["total"])
                    break
        log.info("Account balance: $%.2f", balance)
        return balance
    except Exception as e:
        log.error("Could not fetch balance: %s", e)
        return 0.0


def get_exchange_supported_assets() -> set[str]:
    """
    Read the currently tradable asset universe from the configured
    Hyperliquid endpoint. This is stricter than the channel alias list.
    """
    if not hl_info:
        return set()
    try:
        meta = hl_info.meta()
        return {
            asset.get("name", "").upper()
            for asset in meta.get("universe", [])
            if asset.get("name")
        }
    except Exception as e:
        log.error("Could not fetch exchange asset universe: %s", e)
        return set()

def resolve_asset(raw_asset: str) -> str | None:
    """
    Resolve a raw asset name (e.g. 'Dow Jones', 'Gold', 'BTC') to
    a Hyperliquid-compatible symbol (e.g. 'US30', 'GOLD', 'BTC').
    Returns None if not resolvable.
    """
    if not raw_asset:
        return None
    upper = raw_asset.upper().strip()
    # Direct match
    if upper in SUPPORTED_ASSETS:
        return upper
    # Alias lookup
    resolved = ASSET_ALIASES.get(upper)
    if resolved:
        log.info("Asset alias resolved: %s → %s", raw_asset, resolved)
        return resolved
    # Partial alias match (e.g. "Dow Jones Industrial" → "DOW JONES")
    for alias, symbol in ASSET_ALIASES.items():
        if alias in upper or upper in alias:
            log.info("Asset partial alias resolved: %s → %s", raw_asset, symbol)
            return symbol
    return upper  # Return as-is, will be checked against SUPPORTED_ASSETS later


def parse_optional_float(value):
    """Parse numeric fields from model/image output without guessing."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text or text.lower() in ("null", "none", "n/a"):
        return None
    text = text.replace(",", "")
    match = re.search(r"-?\d+(?:\.\d+)?", text)
    return float(match.group(0)) if match else None


def extract_image_analysis_fields(context: str) -> dict:
    """
    Pull the latest useful structured OCR/vision fields from accumulated text.
    Prefer an activation-stage image over later account/result screenshots.
    """
    candidates = []
    for match in re.finditer(r"Image analysis:(.*?)(?=\n\[Msg|\Z)", context, re.DOTALL):
        raw = match.group(1).replace("\n", " ")
        fields = {}
        for part in raw.split("|"):
            if "=" not in part:
                continue
            key, value = part.split("=", 1)
            fields[key.strip().lower()] = value.strip()
        if fields:
            candidates.append(fields)

    if not candidates:
        return {}

    for fields in reversed(candidates):
        if fields.get("stage", "").lower() == "activation":
            return fields
    for fields in reversed(candidates):
        if fields.get("asset", "null").lower() != "null" or fields.get("action", "null").lower() != "null":
            return fields
    return candidates[-1]


def extract_asset_from_text(context: str) -> str | None:
    upper = context.upper()
    for alias in sorted(ASSET_ALIASES, key=len, reverse=True):
        if re.search(rf"\b{re.escape(alias)}\b", upper):
            return resolve_asset(alias)
    for asset in sorted(SUPPORTED_ASSETS, key=len, reverse=True):
        if re.search(rf"\b{re.escape(asset)}\b", upper):
            return asset
    return None


def build_preparation_fallback_signal(context: str) -> dict | None:
    """
    Deterministic backup for preparation messages like:
    "Planning long in gold", "Guys GOLD long", "Watching BTC shorts".
    """
    asset = extract_asset_from_text(context)
    action = None

    direction_match = ASSET_DIRECTION_RE.search(context)
    if direction_match:
        asset = resolve_asset(direction_match.group(1))
        action = "buy" if direction_match.group(2).lower() == "long" else "sell"
    elif re.search(r"\bplanning\s+long\b|\bgoing\s+long\b", context, re.IGNORECASE):
        action = "buy"
    elif re.search(r"\bplanning\s+short\b|\bgoing\s+short\b", context, re.IGNORECASE):
        action = "sell"
    elif re.search(r"\bbuy on new high\b", context, re.IGNORECASE):
        action = "buy"
    elif re.search(r"\bsell on new low\b", context, re.IGNORECASE):
        action = "sell"

    if not asset or action not in ("buy", "sell"):
        return None

    return {
        "is_signal": True,
        "asset": asset,
        "action": action,
        "entry": None,
        "tp1": None,
        "tp2": None,
        "sl": None,
        "is_update": False,
        "update_type": None,
        "confidence": "medium",
        "reason": "Fallback parsed a preparation/setup message.",
    }


def build_activation_fallback_signal(context: str) -> dict | None:
    """
    Deterministic backup for clear activations when Groq fails or classifies a
    mixed batch as an update. It only activates on strong buy/sell wording.
    """
    explicit_activation = bool(ACTIVATION_RE.search(context))
    image_activation = "stage=activation" in context.lower()
    has_update = bool(EXIT_RE.search(context) or RISK_FREE_RE.search(context) or TARGET_RE.search(context))

    if has_update and not explicit_activation:
        return None
    if not explicit_activation and not image_activation:
        return None

    image_fields = extract_image_analysis_fields(context)
    image_action = (image_fields.get("action") or "").lower()
    image_asset = image_fields.get("asset")

    action = None
    if re.search(r"\bsell now\b|(?:^|:\s*)sell\s*[!.]?\s*$", context, re.IGNORECASE | re.MULTILINE):
        action = "sell"
    elif re.search(r"\bbuy now\b|(?:^|:\s*)buy\s*[!.]?\s*$", context, re.IGNORECASE | re.MULTILINE):
        action = "buy"
    elif image_action in ("buy", "sell"):
        action = image_action
    elif signal_state.pending:
        action = (signal_state.pending["signal"].get("action") or "").lower() or None

    asset = resolve_asset(image_asset) if image_asset and image_asset.lower() != "null" else None
    if not asset:
        asset = extract_asset_from_text(context)
    if not asset and signal_state.pending:
        asset = signal_state.pending["signal"].get("asset")

    if not asset or action not in ("buy", "sell"):
        return None

    fallback = {
        "is_signal": True,
        "asset": asset,
        "action": action,
        "entry": parse_optional_float(image_fields.get("entry")),
        "tp1": parse_optional_float(image_fields.get("tp1")),
        "tp2": parse_optional_float(image_fields.get("tp2")),
        "sl": parse_optional_float(image_fields.get("sl")),
        "is_update": False,
        "update_type": None,
        "confidence": "medium",
        "reason": "Fallback parsed a strong activation message and structured image/context fields.",
    }
    log.info("Fallback activation signal built: %s", fallback)
    return fallback


def has_trade_context(text: str) -> bool:
    """True when the current message already contains enough context to act."""
    image_fields = extract_image_analysis_fields(text)
    image_action = (image_fields.get("action") or "").lower()
    image_asset = image_fields.get("asset")

    has_action = bool(
        image_action in ("buy", "sell")
        or re.search(r"\b(buy now|sell now)\b", text, re.IGNORECASE)
        or (signal_state.pending and signal_state.pending["signal"].get("action"))
    )
    has_asset = bool(
        (image_asset and image_asset.lower() != "null")
        or extract_asset_from_text(text)
        or (signal_state.pending and signal_state.pending["signal"].get("asset"))
    )
    return has_action and has_asset


def is_ignored_chatter(text: str) -> bool:
    cleaned = " ".join(text.lower().split())
    if not cleaned:
        return True
    if IGNORED_CHATTER_RE.search(cleaned):
        if not (
            ACTIVATION_RE.search(cleaned)
            or PREPARATION_RE.search(cleaned)
            or ASSET_DIRECTION_RE.search(cleaned)
            or extract_image_analysis_fields(text)
        ):
            return True
    return False


def calculate_position_size(balance: float, entry: float, sl: float, asset: str) -> tuple:
    """
    Calculate position size using fixed % risk method.

    Formula:
        Risk Amount  = Balance × (RISK_PER_TRADE_PCT / 100)
        SL Distance  = abs(Entry - SL)
        SL %         = SL Distance / Entry
        Trade Size $ = Risk Amount / SL %
        Lot Size     = Trade Size $ / Entry

    Returns: (lot_size, trade_size_usd, method_used)
    """
    if REQUIRE_SL and (not sl or sl == 0):
        log.warning("No SL — trade blocked because REQUIRE_SL is enabled")
        return 0, 0, "blocked_missing_sl"

    if not sl or sl == 0 or not entry or entry == 0:
        fallback = min(balance * (RISK_PER_TRADE_PCT / 100), MAX_TRADE_USD)
        fallback = max(fallback, 1.0)
        lots     = round(fallback / entry, 6) if entry else 0
        log.info(
            "No SL — using %.1f%% balance fallback notional $%.2f",
            RISK_PER_TRADE_PCT,
            fallback,
        )
        return lots, fallback, "balance_pct_no_sl"

    risk_amount    = balance * (RISK_PER_TRADE_PCT / 100)
    sl_distance    = abs(entry - sl)
    sl_pct         = sl_distance / entry

    if sl_pct == 0:
        fallback = min(FALLBACK_TRADE_USD, MAX_TRADE_USD)
        lots     = round(fallback / entry, 6)
        return lots, fallback, "fallback_zero_sl"

    trade_size_usd = risk_amount / sl_pct
    trade_size_usd = min(trade_size_usd, MAX_TRADE_USD)
    trade_size_usd = max(trade_size_usd, 1.0)
    lot_size       = round(trade_size_usd / entry, 6)

    log.info(
        "Risk sizing: balance=$%.2f | risk=%.1f%% | risk_amt=$%.2f | "
        "sl_dist=%.4f (%.2f%%) | trade=$%.2f | lots=%s",
        balance, RISK_PER_TRADE_PCT, risk_amount,
        sl_distance, sl_pct * 100, trade_size_usd, lot_size
    )
    return lot_size, trade_size_usd, "risk_based"


def place_protection_orders(asset: str, is_buy: bool, lot_size: float, tp1=None, sl=None) -> list[str]:
    """Place reduce-only TP/SL orders for an open position."""
    failed_protection: list[str] = []

    if not hl_exchange:
        return ["exchange_unavailable"]

    try:
        if tp1 is not None:
            tp_result = hl_exchange.order(
                asset,
                not is_buy,
                lot_size,
                float(tp1),
                {"limit": {"tif": "Gtc"}},
                reduce_only=True,
            )
            if not tp_result or tp_result.get("status") != "ok":
                failed_protection.append("TP")
    except Exception as e:
        log.error("TP order failed for %s: %s", asset, e)
        failed_protection.append("TP")

    try:
        if sl is not None:
            sl_result = hl_exchange.order(
                asset,
                not is_buy,
                lot_size,
                float(sl),
                {"trigger": {"triggerPx": float(sl), "isMarket": True, "tpsl": "sl"}},
                reduce_only=True,
            )
            if not sl_result or sl_result.get("status") != "ok":
                failed_protection.append("SL")
    except Exception as e:
        log.error("SL order failed for %s: %s", asset, e)
        failed_protection.append("SL")

    return failed_protection


# ══════════════════════════════════════════════════════════════════════════════
#  TELEGRAM NOTIFICATION
# ══════════════════════════════════════════════════════════════════════════════

async def notify(message: str):
    """Send a message to yourself via your Telegram bot."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        import aiohttp
        url     = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"}
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload) as resp:
                if resp.status == 200:
                    log.info("Notification sent: %s", message[:80])
                else:
                    log.error("Notification failed: %s", await resp.text())
    except Exception as e:
        log.error("Notify error: %s", e)


# ══════════════════════════════════════════════════════════════════════════════
#  GROQ AI SIGNAL INTERPRETER
# ══════════════════════════════════════════════════════════════════════════════

def interpret_signal(combined_context: str) -> dict:
    """
    Pass the full multi-message context to Groq AI and extract trade signal.

    The context contains multiple messages grouped together, e.g.:
      [Msg 1 @ 19:05]: Planning Long entry in Dow Jones
      [Msg 2 @ 19:05]: Buy on new high above the line
      [Msg 3 @ 19:06]: Activated
    """
    prompt = f"""You are a trading signal interpreter. You will receive a group of 
consecutive messages from a Telegram trading channel (Booming Bulls Academy).
These messages together form one trade signal — they are sent one after another
within a few minutes.

Your job is to read ALL messages together and piece together the full signal.

Messages:
\"\"\"{combined_context}\"\"\"

IMPORTANT CONTEXT RULES:
- "Planning Long entry in Dow Jones" → asset=US30, action=buy
- "Planning Short entry in Dow Jones" → asset=US30, action=sell
- "Buy on new high above the line" → confirms action=buy, entry is a breakout (no fixed price)
- "Sell on new low below the line" → confirms action=sell, entry is a breakout
- "Activated" or "Active" alone → confirms the trade is live, use the asset/action from earlier messages
- "Planning", "Watching", "Confirming", "Waiting", "Be Ready" are preparation only, not execution
- Only "Activated", "Active", "Buy now", "Sell now", or a direct standalone
  "Buy" / "Sell" message should be considered execution confirmation
- "Dow Jones" or "Dow" → asset=US30
- "Nasdaq" or "NAS100" → asset=USTEC
- "S&P" or "SPX" → asset=SPX
- "Gold" or "XAUUSD" → asset=GOLD
- "Silver" or "XAGUSD" → asset=SILVER
- "Oil" or "Crude" → asset=WTIOIL
- If no explicit entry price, set entry=null (market order will be used)
- If no explicit SL/TP, set them to null
- If SL is described only as "recent high", "recent low", "cheap SL", or shown in an image,
  set sl=null unless there is an explicit numeric stop-loss price in the text
- "Image analysis:" lines are extracted from Telegram chart images. Treat them
  as context, but only use numeric SL/TP/entry values when confidence is not low.

Return ONLY a JSON object with these exact keys:
{{
  "is_signal": true or false,
  "asset": "Hyperliquid symbol (US30, USTEC, SPX, GOLD, SILVER, BTC etc.) or null",
  "action": "buy or sell (null if not a signal)",
  "entry": entry price as number or null,
  "tp1": first take profit as number or null,
  "tp2": second take profit as number or null,
  "sl": stop loss as number or null,
  "is_update": true if this is an update to an existing trade (target hit, move SL, exit),
  "update_type": "target_hit or sl_update or close or null",
  "confidence": "high / medium / low — how confident you are this is a real signal",
  "reason": "brief explanation of what these messages mean together"
}}

Update detection rules:
- "First Target Hit" or "Target 1 Hit"      → is_update=true, update_type=target_hit
- "Make this trade Risk free" or "Move SL"  → is_update=true, update_type=sl_update
- "Book profits" or "Exit" or "Close"       → is_update=true, update_type=close

Return pure JSON only. No markdown. No code fences.
"""
    try:
        response = groq_client.chat.completions.create(
            model="llama-3.3-70b-versatile",
            max_tokens=600,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "You are a precise JSON-only trading signal extractor. "
                        "You understand that trading channels send fragmented messages "
                        "and you must piece them together to understand the full signal. "
                        "Never return markdown, only raw JSON."
                    )
                },
                {"role": "user", "content": prompt}
            ]
        )
        raw     = response.choices[0].message.content or ""
        cleaned = raw.strip()
        # Strip markdown fences if model adds them despite instructions
        if cleaned.startswith("```"):
            cleaned = cleaned[cleaned.index("\n") + 1:]
        if cleaned.endswith("```"):
            cleaned = cleaned[:-3].rstrip()
        result = json.loads(cleaned)

        # Post-process: resolve asset aliases
        if result.get("asset"):
            result["asset"] = resolve_asset(result["asset"])

        return result

    except Exception as e:
        log.error("Groq interpretation error: %s", e)
        return {"is_signal": False, "reason": str(e)}


# ══════════════════════════════════════════════════════════════════════════════
#  TRADE EXECUTION
# ══════════════════════════════════════════════════════════════════════════════

async def execute_trade(signal: dict):
    """Execute a trade on Hyperliquid using a fixed test lot size."""
    if not ensure_hyperliquid_connected():
        await notify("⚠️ Hyperliquid not connected — trade skipped.")
        return

    asset = (signal.get("asset") or "").upper()
    action = (signal.get("action") or "").lower()
    entry = signal.get("entry")
    tp1 = signal.get("tp1")
    sl = signal.get("sl")

    if not asset or action not in ("buy", "sell"):
        log.warning("Invalid signal — skipping: %s", signal)
        return

    if asset not in SUPPORTED_ASSETS:
        await notify(" | ".join([
            "⚠️ Signal Skipped",
            f"Asset: {asset} is not recognized by the bot.",
            f"Signal: {action.upper()} | TP: {tp1} | SL: {sl}",
        ]))
        return

    exchange_assets = get_exchange_supported_assets()
    if exchange_assets and asset not in exchange_assets:
        await notify(" | ".join([
            "ℹ️ Signal Detected — Notify Only",
            f"Asset  : {asset}",
            f"Action : {action.upper()}",
            "Reason : The configured Hyperliquid endpoint does not list this asset.",
            "Bot action: no order sent during testing.",
        ]))
        return

    is_buy = action == "buy"

    current_price = 0.0
    try:
        meta = hl_info.all_mids() if hl_info else {}
        current_price = float(meta.get(asset, 0) or 0)
    except Exception as e:
        log.warning("Could not fetch price for %s; continuing with market entry: %s", asset, e)

    effective_reference = None
    if entry:
        try:
            effective_reference = float(entry)
        except Exception:
            effective_reference = None
    if not effective_reference and current_price:
        effective_reference = current_price

    if REQUIRE_SL and not sl:
        await notify(" | ".join([
            "⚠️ Trade Skipped — Missing SL",
            f"Asset  : {asset}",
            f"Action : {action.upper()}",
            "Reason : No numeric stop-loss was found and REQUIRE_SL is enabled.",
        ]))
        return

    if sl and effective_reference:
        sl_value = float(sl)
        if is_buy and sl_value >= effective_reference:
            await notify(" | ".join([
                "⚠️ Trade Skipped — Invalid SL",
                f"BUY {asset} needs SL below entry/current price.",
                f"Entry: {effective_reference} | SL: {sl_value}",
            ]))
            return
        if not is_buy and sl_value <= effective_reference:
            await notify(" | ".join([
                "⚠️ Trade Skipped — Invalid SL",
                f"SELL {asset} needs SL above entry/current price.",
                f"Entry: {effective_reference} | SL: {sl_value}",
            ]))
            return
    elif sl:
        log.info("Skipping SL direction validation for %s because no live reference price was available", asset)

    balance = get_account_balance() if hl_info else 0.0
    lot_size = TEST_FIXED_LOT_SIZE
    estimated_notional = current_price * lot_size if current_price else None

    log.info(
        "Placing %s %s | fixed_test_lot=%s | ref_price=%s | estimated_notional=%s",
        action, asset, lot_size, current_price or effective_reference or 0, estimated_notional or 0,
    )

    result = hl_exchange.market_open(asset, is_buy, lot_size)

    if result and result.get("status") == "ok":
        if signal_state.active is not None:
            signal_state.active["lot_size"] = lot_size
            signal_state.active["reference_price"] = current_price or effective_reference

        failed_protection = place_protection_orders(asset, is_buy, lot_size, tp1, sl)
        if signal_state.active is not None:
            signal_state.active["last_protection_signature"] = (tp1, sl)
            signal_state.active["tp1"] = tp1
            signal_state.active["sl"] = sl

        if tp1 or sl:
            protection_summary = "TP/SL placed"
            if failed_protection:
                protection_summary = f"Protection failed: {', '.join(failed_protection)}"
        else:
            protection_summary = "Waiting for later TP/SL update"

        rr_text = "N/A"
        if sl and tp1 and effective_reference:
            sl_dist = abs(effective_reference - float(sl))
            tp_dist = abs(float(tp1) - effective_reference)
            if sl_dist > 0:
                rr_text = f"1:{round(tp_dist / sl_dist, 2)}"

        ref_suffix = f" | Ref: ${current_price}" if current_price else ""
        await notify(chr(10).join([
            "✅ Market Trade Opened",
            f"Asset    : {asset}",
            f"Action   : {action.upper()}",
            f"Balance  : ${balance:.2f}",
            f"Size     : {lot_size:.4f} lots (test mode)",
            f"Entry    : Market order{ref_suffix}",
            f"TP       : {('$' + str(tp1)) if tp1 else 'Not set'}",
            f"SL       : {('$' + str(sl)) if sl else 'Not set'}",
            f"Protection: {protection_summary}",
            f"R:R      : {rr_text}",
            "Bot action: market order sent",
        ]))

        if not tp1 and not sl:
            await notify(chr(10).join([
                "⏳ Trade Opened - Waiting for TP/SL",
                f"Asset  : {asset}",
                f"Action : {action.upper()}",
                f"Lot size: {lot_size:.4f}",
                "Bot action: entry placed, protection will be added when the channel posts numeric TP/SL.",
            ]))
    else:
        error = result.get("response", {}) if result else "Unknown error"
        await notify(chr(10).join([
            f"❌ Trade Failed for {asset}",
            f"Reason: {error}",
        ]))
        log.error("Trade failed: %s", result)

    return


async def handle_trade_update(signal: dict):
    """Notify about updates to existing trades and attach TP/SL when available."""
    update_type = signal.get("update_type")
    asset = signal.get("asset", "Unknown")
    reason = signal.get("reason", "")
    active = signal_state.active or {}
    active_signal = active.get("signal") if isinstance(active, dict) else None
    active_asset = (active_signal.get("asset") if active_signal else active.get("asset") or "Unknown")
    active_action = (active_signal.get("action") if active_signal else active.get("action") or "").lower()
    active_lot_size = float(active.get("lot_size") or TEST_FIXED_LOT_SIZE)

    if active_signal and active_asset == asset and update_type in ("target_hit", "sl_update"):
        signature = (signal.get("tp1"), signal.get("sl"))
        if signature != active.get("last_protection_signature") and (signal.get("tp1") is not None or signal.get("sl") is not None):
            failed = place_protection_orders(asset, active_action == "buy", active_lot_size, signal.get("tp1"), signal.get("sl"))
            active["last_protection_signature"] = signature
            active["tp1"] = signal.get("tp1")
            active["sl"] = signal.get("sl")
            signal_state.active = active

            if failed:
                await notify(chr(10).join([
                    "⚠️ Protection Update Sent With Issues",
                    f"Asset : {asset}",
                    "Bot action: protection order(s) attempted for the active trade.",
                    f"Failed: {', '.join(failed)}",
                    f"Note  : {reason}",
                ]))
            else:
                await notify(chr(10).join([
                    "✅ Protection Updated",
                    f"Asset : {asset}",
                    "Bot action: TP/SL attached or refreshed for the active trade.",
                    f"Note  : {reason}",
                ]))
            return

    messages = {
        "target_hit": chr(10).join([
            "🎯 Target Update",
            f"Asset : {asset}",
            "Action needed: consider booking partial profit or moving SL to entry.",
            "Bot action: notification only.",
            f"Note  : {reason}",
        ]),
        "sl_update": chr(10).join([
            "🔒 Risk-Free Update",
            f"Asset : {asset}",
            "Action needed: move SL to entry/breakeven.",
            "Bot action: notification only.",
            f"Note  : {reason}",
        ]),
        "close": chr(10).join([
            "🚪 Exit Update",
            f"Asset : {asset}",
            "Action needed: close or reduce the open position.",
            "Bot action: notification only.",
            f"Note  : {reason}",
        ]),
    }
    msg = messages.get(update_type)
    if msg:
        await notify(msg)


async def handle_result_only_update(context: str):
    await notify(
        f"📊 Result/History Update\n"
        f"Bot action: notification only.\n"
        f"Reason: message/image looks like past trade history, prop-firm result, or account proof.\n"
        f"Context:\n{context[:250]}"
    )


# ══════════════════════════════════════════════════════════════════════════════
#  ACCUMULATED MESSAGE PROCESSOR
#  This is called by the accumulator after the wait window expires
# ══════════════════════════════════════════════════════════════════════════════

async def process_accumulated_messages(combined_context: str):
    """Process a batch of accumulated messages as one combined signal."""
    log.info("Processing accumulated context:\n%s", combined_context)

    if RESULT_SCREEN_RE.search(combined_context):
        await handle_result_only_update(combined_context)
        return

    stage = classify_channel_stage(combined_context)
    analysis_context = (
        signal_state.build_activation_context(combined_context)
        if stage == "activation"
        else combined_context
    )

    signal = interpret_signal(analysis_context)
    log.info("Signal result: %s", json.dumps(signal))

    if stage == "activation" and (
        not signal.get("is_signal")
        or not signal.get("action")
        or signal.get("is_update")
    ):
        fallback_signal = build_activation_fallback_signal(analysis_context)
        if fallback_signal:
            log.info("Using deterministic activation fallback")
            signal = fallback_signal

    confidence = signal.get("confidence", "low")

    if stage == "preparation":
        if not (signal.get("asset") or signal.get("action")):
            fallback_signal = build_preparation_fallback_signal(combined_context)
            if fallback_signal:
                log.info("Using deterministic preparation fallback")
                signal = fallback_signal
        if signal.get("asset") or signal.get("action"):
            signal_state.store_pending(signal, combined_context)
            await notify(
                f"🕒 Setup Detected — No Order Sent\n"
                f"Asset  : {signal.get('asset') or 'Unknown'}\n"
                f"Action : {(signal.get('action') or 'Unknown').upper()}\n"
                f"Status : preparation only\n"
                f"Waiting: Activated / Buy now / Sell now"
            )
        else:
            log.info("Preparation message without clear asset/action; no trade.")
        return

    if stage in ("target", "risk_free", "exit") or (
        signal.get("is_update") and stage != "activation"
    ):
        await handle_trade_update(signal)
        return

    if stage != "activation":
        log.info("No strong activation found; no trade. Stage=%s", stage)
        return

    if signal.get("is_signal") and signal.get("action"):
        # Skip low confidence signals to avoid false trades
        if confidence == "low":
            await notify(
                f"⚠️ Signal Skipped — Low Confidence\n"
                f"Asset  : {signal.get('asset')}\n"
                f"Action : {(signal.get('action') or '').upper()}\n"
                f"Bot action: no order sent\n"
                f"Reason : {signal.get('reason')}\n"
                f"Context:\n{combined_context[:300]}"
            )
            return

        if not signal_state.pending and not signal.get("asset"):
            await notify(
                f"⚠️ Activation Ignored — No Setup\n"
                f"Bot action: no order sent\n"
                f"Reason: activation text arrived, but no recent asset/action setup was stored."
            )
            return

        if not signal.get("sl"):
            await notify(
                f"⚠️ Unprotected Entry Confirmed\n"
                f"Asset  : {signal.get('asset')}\n"
                f"Action : {(signal.get('action') or '').upper()}\n"
                f"SL     : not available yet\n"
                f"Size   : {RISK_PER_TRADE_PCT}% of balance as trade notional, "
                f"capped at ${MAX_TRADE_USD}.\n"
                f"Warning: no exchange SL will be placed until a clear SL/update appears."
            )

        if not signal_state.mark_executed(signal, analysis_context):
            log.warning("Duplicate activation skipped: %s", signal)
            await notify(
                f"ℹ️ Duplicate Signal Ignored\n"
                f"Asset  : {signal.get('asset') or 'Unknown'}\n"
                f"Action : {(signal.get('action') or '').upper()}\n"
                f"Bot action: notify only, no additional order sent."
            )
            return

        bal      = get_account_balance() if hl_info else 0.0
        risk_amt = bal * RISK_PER_TRADE_PCT / 100
        await notify(
            f"📡 Activation Confirmed — Sending Order\n"
            f"Asset  : {signal.get('asset')}\n"
            f"Action : {(signal.get('action') or '').upper()}\n"
            f"Entry  : {signal.get('entry') or 'Market Price'}\n"
            f"TP1    : {signal.get('tp1') or 'Not set'} | TP2: {signal.get('tp2') or 'Not set'}\n"
            f"SL     : {signal.get('sl') or 'Not set'}\n"
            f"Confidence: {confidence}\n"
            f"Balance: ${bal:.2f}\n"
            f"Size rule: ${risk_amt:.2f} notional cap before max-trade limit\n"
            f"Bot action: placing market order now"
        )
        await execute_trade(signal)

    else:
        log.info("Not a trade signal. Reason: %s", signal.get("reason"))


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

async def main():
    log.info("Starting channel_trade_bot...")
    log.info("Listening to: %s", TELEGRAM_CHANNEL)
    log.info(
        "Accumulator wait: %ds | Activation delay: %ds | Text-only activation delay: %ds | Context window: %ds",
        ACCUMULATOR_WAIT_SEC,
        ACTIVATION_PROCESS_DELAY_SEC,
        TEXT_ONLY_ACTIVATION_DELAY_SEC,
        CONTEXT_WINDOW_SEC,
    )

    ensure_hyperliquid_connected()
    balance = get_account_balance() if hl_info else 0.0

    await notify(
        f"🤖 Channel Trade Bot Started!\n"
        f"Channel  : {TELEGRAM_CHANNEL}\n"
        f"Balance  : ${balance:.2f}\n"
        f"No-SL size: {RISK_PER_TRADE_PCT}% balance, capped at ${MAX_TRADE_USD}\n"
        f"Test lot  : {TEST_FIXED_LOT_SIZE:.4f} lots\n"
        f"SL required: {'Yes' if REQUIRE_SL else 'No'}\n"
        f"Vision OCR: {'On' if ENABLE_IMAGE_VISION else 'Off'}\n"
        f"Setup wait: {ACCUMULATOR_WAIT_SEC}s | Activation wait: {ACTIVATION_PROCESS_DELAY_SEC}s\n"
        f"Text-only activation wait: {TEXT_ONLY_ACTIVATION_DELAY_SEC}s\n"
        f"Started  : {datetime.now().strftime('%H:%M:%S')}"
    )

    client = TelegramClient("channel_trade_session", TELEGRAM_API_ID, TELEGRAM_API_HASH)

    @client.on(events.NewMessage(chats=TELEGRAM_CHANNEL))
    async def handle_new_message(event):
        message_text = event.message.message or ""
        text_parts = []

        if message_text.strip():
            text_parts.append(message_text.strip())

        if event.message.media and ENABLE_IMAGE_VISION:
            try:
                media_bytes = await event.message.download_media(file=bytes)
                mime_type = getattr(event.message.file, "mime_type", None) or "image/jpeg"
                if media_bytes and mime_type.startswith("image/"):
                    vision_result = await asyncio.to_thread(
                        analyze_chart_image, media_bytes, mime_type
                    )
                    vision_text = format_image_analysis(vision_result)
                    if vision_text:
                        text_parts.append(vision_text)
                        log.info("Image analysis added: %s", vision_text[:180])
                    else:
                        log.info(
                            "Image analysis not useful: %s",
                            vision_result.get("reason", "unknown"),
                        )
                else:
                    log.info("Skipping non-image media for vision: %s", mime_type)
            except Exception as e:
                log.error("Could not analyze Telegram media: %s", e)

        # Skip messages where neither text nor image analysis gives usable context.
        if not text_parts or len(" ".join(text_parts).strip()) < 3:
            log.info("Skipping message without usable text/image context")
            return

        text = "\n".join(text_parts)
        if is_ignored_chatter(text):
            log.info("Ignoring chatter/non-signal message: %s", text[:120])
            return
        log.info("New message received: %s", text[:120])

        # Always add to accumulator buffer
        accumulator.add_message(text)

        # Strong activation must be handled quickly; preparation can wait longer
        # so fragmented setup messages can arrive.
        stage = classify_channel_stage(text)
        if stage == "activation":
            delay_sec = (
                ACTIVATION_PROCESS_DELAY_SEC
                if has_trade_context(text)
                else TEXT_ONLY_ACTIVATION_DELAY_SEC
            )
            log.info(
                "Activation trigger detected — scheduling processing in %ds",
                delay_sec,
            )
            accumulator.schedule_processing(
                process_accumulated_messages,
                delay_sec,
            )
        elif accumulator.is_trigger_message(text):
            log.info("Trigger detected — scheduling accumulator processing")
            accumulator.schedule_processing(process_accumulated_messages)
        else:
            log.info("Non-trigger message buffered (waiting for trigger)")

    while True:
        try:
            ensure_hyperliquid_connected()
            await client.start()
            log.info("Telegram connected! Waiting for signals from %s ...", TELEGRAM_CHANNEL)
            await client.run_until_disconnected()
        except Exception as e:
            log.error("Telegram connection loop failed: %s", e)
        finally:
            try:
                await client.disconnect()
            except Exception as e:
                log.warning("Telegram disconnect cleanup failed: %s", e)
        log.info("Retrying Telegram connection in 60s...")
        await asyncio.sleep(60)


if __name__ == "__main__":
    asyncio.run(main())
