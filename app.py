"""
PhantomLookup — Backend v3
Flask + Telethon | StringSession | Clean structured output | Privacy-safe
"""

# ── Load .env FIRST — before any os.getenv() ─────────────────────────────────
import os
from dotenv import load_dotenv
load_dotenv()

import json
import asyncio
import threading
import logging
import time
from datetime import datetime, timedelta

from flask import Flask, request, jsonify
from flask_cors import CORS
from telethon import TelegramClient, events
from telethon.sessions import StringSession

# ─────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────
API_ID      = int(os.getenv("TELEGRAM_API_ID", "0"))
API_HASH    = os.getenv("TELEGRAM_API_HASH", "").strip()
SESSION_STR = os.getenv("TELEGRAM_SESSION", "").strip()
GROUP_ID    = int(os.getenv("TELEGRAM_GROUP_ID", "0"))
RESULT_TTL  = 300  # seconds

_errs = []
if not API_ID:      _errs.append("TELEGRAM_API_ID missing")
if not API_HASH:    _errs.append("TELEGRAM_API_HASH missing")
if not SESSION_STR: _errs.append("TELEGRAM_SESSION missing — run generate_session.py")
if not GROUP_ID:    _errs.append("TELEGRAM_GROUP_ID missing")
if _errs:
    for e in _errs: log.error(f"❌ {e}")
    raise SystemExit("Fix .env and restart.")

log.info(f"✅ Config loaded  API_ID={API_ID}  GROUP_ID={GROUP_ID}")

# ─────────────────────────────────────────────
# Flask
# ─────────────────────────────────────────────
app = Flask(__name__)
CORS(app, origins="*")

# ─────────────────────────────────────────────
# Shared state
# ─────────────────────────────────────────────
_lock   = threading.Lock()
pending : dict[str, threading.Event] = {}
results : dict[str, dict]            = {}

_tg_loop   : asyncio.AbstractEventLoop = None
_tg_client : TelegramClient            = None

# ─────────────────────────────────────────────
# PRIVACY: fields to strip before returning data
# ─────────────────────────────────────────────
STRIP_FIELDS = {
    "developer", "requested_by", "dev", "bot", "bot_name",
    "source", "powered_by", "credits", "credit", "by",
}

# ─────────────────────────────────────────────
# FIELD EXTRACTION MAP
# All known key aliases → canonical field name
# ─────────────────────────────────────────────
FIELD_ALIASES = {
    # Name
    "name":         "name",
    "fullname":     "name",
    "full_name":    "name",
    "subscriber":   "name",
    "subscriber_name": "name",
    # Father name
    "fname":        "father_name",
    "father":       "father_name",
    "father_name":  "father_name",
    "fathername":   "father_name",
    "f_name":       "father_name",
    # Address
    "address":      "address",
    "addr":         "address",
    "full_address": "address",
    # City
    "city":         "city",
    # State
    "state":        "state",
    # Pincode
    "pincode":      "pincode",
    "pin":          "pincode",
    "zip":          "pincode",
    # Circle / telecom region
    "circle":       "circle",
    "region":       "circle",
    "telecom_circle": "circle",
    # Operator
    "operator":     "operator",
    "carrier":      "carrier",
    "telecom":      "operator",
    "network":      "operator",
    # Mobile (primary)
    "mobile":       "mobile",
    "phone":        "mobile",
    "number":       "mobile",
    "mobilenumber": "mobile",
    "mobile_number": "mobile",
    "msisdn":       "mobile",
    # Alt number
    "alt":          "alt",
    "alternate":    "alt",
    "alt_number":   "alt",
    "alt_mobile":   "alt",
    "alternative":  "alt",
    # Email
    "email":        "email",
    "email_id":     "email",
    # DOB
    "dob":          "dob",
    "date_of_birth": "dob",
    "birthdate":    "dob",
    # Gender
    "gender":       "gender",
    # LTE/IMEI
    "imei":         "imei",
    "imsi":         "imsi",
}

# Canonical field display order & labels
DISPLAY_FIELDS = [
    ("name",        "NAME",         True),   # (key, label, highlighted)
    ("father_name", "FATHER NAME",  False),
    ("mobile",      "MOBILE",       True),
    ("alt",         "ALT NUMBER",   False),
    ("address",     "ADDRESS",      False),
    ("city",        "CITY",         False),
    ("state",       "STATE",        False),
    ("pincode",     "PINCODE",      False),
    ("circle",      "CIRCLE",       False),
    ("operator",    "OPERATOR",     False),
    ("email",       "EMAIL",        False),
    ("dob",         "DATE OF BIRTH",False),
    ("gender",      "GENDER",       False),
    ("imei",        "IMEI",         False),
    ("imsi",        "IMSI",         False),
]


def _normalise_number(number: str) -> str:
    return str(number).strip().lstrip("+").replace(" ", "").replace("-", "")


def _flatten(val) -> str:
    """Safely convert any value to a display string. Fixes [object Object] bug."""
    if val is None:
        return ""
    if isinstance(val, dict):
        # e.g. {"city": "Delhi", "state": "Delhi"} → "Delhi, Delhi"
        parts = [str(v) for v in val.values() if v]
        return ", ".join(parts)
    if isinstance(val, list):
        return ", ".join(_flatten(v) for v in val if v)
    return str(val).strip()


def _extract(raw: dict) -> dict:
    """
    Given raw JSON from the bot:
    1. Strip privacy fields
    2. Map all aliases to canonical keys
    3. Flatten any nested objects/arrays to strings
    4. Return clean structured dict
    """
    # Step 1: strip private fields (case-insensitive)
    cleaned = {
        k: v for k, v in raw.items()
        if k.lower().strip() not in STRIP_FIELDS
    }

    # Step 2: map to canonical
    canonical: dict[str, str] = {}
    used_raw_keys: set[str] = set()

    for raw_key, raw_val in cleaned.items():
        lk = raw_key.lower().strip()
        canon = FIELD_ALIASES.get(lk)
        if canon and canon not in canonical:
            flat = _flatten(raw_val)
            if flat:
                canonical[canon] = flat
                used_raw_keys.add(lk)

    # Step 3: catch-all — any leftover keys not in aliases
    extras: dict[str, str] = {}
    for raw_key, raw_val in cleaned.items():
        lk = raw_key.lower().strip()
        if lk not in FIELD_ALIASES and lk not in STRIP_FIELDS and lk not in ("input", "query"):
            flat = _flatten(raw_val)
            if flat:
                extras[raw_key] = flat

    return {"fields": canonical, "extras": extras}


def _match_pending(data: dict) -> str | None:
    """Match a bot JSON response to a pending lookup number."""
    def norm(v): return _normalise_number(str(v))

    candidates = []
    for field in ("input", "mobile", "phone", "number", "mobilenumber",
                  "query", "msisdn", "target", "Input", "Mobile", "Phone", "Number"):
        v = data.get(field)
        if v:
            candidates.append(norm(v))

    with _lock:
        pkeys = list(pending.keys())

    for c in candidates:
        if c in pkeys:
            return c
        for p in pkeys:
            if p.endswith(c) or c.endswith(p):
                return p
    return None


# ─────────────────────────────────────────────
# Telethon thread
# ─────────────────────────────────────────────
def _telegram_thread():
    global _tg_loop, _tg_client

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _tg_loop = loop

    client = TelegramClient(StringSession(SESSION_STR), API_ID, API_HASH, loop=loop)
    _tg_client = client

    @client.on(events.NewMessage(chats=GROUP_ID))
    async def _on_msg(event):
        text = event.raw_text.strip()

        # Strip markdown code fences
        if "```" in text:
            text = "\n".join(
                ln for ln in text.splitlines()
                if not ln.strip().startswith("```")
            ).strip()

        try:
            raw_data = json.loads(text)
        except json.JSONDecodeError:
            return

        if not isinstance(raw_data, dict):
            return

        log.info(f"[TG] JSON received — keys: {list(raw_data.keys())}")

        matched = _match_pending(raw_data)
        if not matched:
            log.info("[TG] No pending lookup matched.")
            return

        log.info(f"[TG] ✅ Matched → {matched}")

        extracted = _extract(raw_data)

        with _lock:
            results[matched] = {
                "fields":  extracted["fields"],
                "extras":  extracted["extras"],
                "expires": datetime.utcnow() + timedelta(seconds=RESULT_TTL),
            }
            evt = pending.get(matched)

        if evt:
            evt.set()

    async def _run():
        await client.connect()
        if not await client.is_user_authorized():
            log.error("❌ Session unauthorized. Re-run generate_session.py.")
            return
        me = await client.get_me()
        log.info(f"✅ Signed in as: {me.first_name} (@{me.username})")
        log.info(f"✅ Monitoring group: {GROUP_ID}")
        await client.run_until_disconnected()

    loop.run_until_complete(_run())


# ─────────────────────────────────────────────
# Thread-safe Telegram send
# ─────────────────────────────────────────────
def _tg_send(number: str):
    if _tg_loop is None or _tg_client is None:
        raise RuntimeError("Telethon not ready. Retry in a moment.")

    async def _send():
        await _tg_client.send_message(GROUP_ID, f"/num {number}")
        log.info(f"📤 Sent /num {number} → group {GROUP_ID}")

    future = asyncio.run_coroutine_threadsafe(_send(), _tg_loop)
    future.result(timeout=10)


# ─────────────────────────────────────────────
# Evict stale results
# ─────────────────────────────────────────────
def _evict():
    now = datetime.utcnow()
    with _lock:
        for k in list(results):
            if results[k]["expires"] < now:
                del results[k]
                pending.pop(k, None)


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────
@app.route("/health", methods=["GET"])
def health():
    connected = False
    try:
        connected = bool(_tg_client and _tg_client.is_connected())
    except Exception:
        pass
    return jsonify({"status": "ok", "connected": connected, "group_id": GROUP_ID})


@app.route("/lookup", methods=["POST"])
def lookup():
    _evict()
    body = request.get_json(silent=True) or {}
    raw  = str(body.get("number", "")).strip()

    if not raw:
        return jsonify({"error": "Missing 'number' field."}), 400

    key = _normalise_number(raw)
    if not key.isdigit() or len(key) < 7:
        return jsonify({"error": f"Invalid number: {raw}"}), 400

    with _lock:
        if key in results:
            return jsonify({"status": "already_found", "number": key}), 200
        if key in pending:
            return jsonify({"status": "already_pending", "number": key}), 202
        evt = threading.Event()
        pending[key] = evt

    try:
        _tg_send(raw)
    except Exception as e:
        with _lock:
            pending.pop(key, None)
        log.error(f"Telegram send error: {e}")
        return jsonify({"error": f"Telegram send failed: {str(e)}"}), 500

    return jsonify({"status": "pending", "number": key}), 202


@app.route("/result/<number>", methods=["GET"])
def get_result(number: str):
    key = _normalise_number(number)
    _evict()

    with _lock:
        if key in results:
            r = results.pop(key)
            pending.pop(key, None)
            return jsonify({
                "status": "found",
                "fields": r["fields"],   # clean canonical fields
                "extras": r["extras"],   # any additional non-sensitive fields
            }), 200
        if key in pending:
            return jsonify({"status": "pending"}), 202

    return jsonify({"status": "not_found", "error": f"No lookup for {number}."}), 404


@app.route("/cancel/<number>", methods=["DELETE"])
def cancel(number: str):
    key = _normalise_number(number)
    with _lock:
        pending.pop(key, None)
        results.pop(key, None)
    return jsonify({"status": "cancelled"}), 200

@app.route("/", methods=["GET"])
def root():
    return jsonify({"status": "ok"})
# ─────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────
if __name__ == "__main__":
    log.info("Starting Telethon thread...")
    t = threading.Thread(target=_telegram_thread, daemon=True, name="telethon")
    t.start()

    log.info("Waiting 4s for Telethon to connect...")
    time.sleep(4)

    port = int(os.environ.get("PORT", "5000"))
    log.info(f"Starting Flask on 0.0.0.0:{port}")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
