import os
import logging
import threading
import asyncio
from functools import wraps
from datetime import datetime

from flask import Flask, request, jsonify
from flask_cors import CORS
from supabase import create_client, Client
from cryptography.fernet import Fernet
from dotenv import load_dotenv

load_dotenv()

from metaapi_cloud_sdk import MetaApi

# ── Logging ───────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ── App ───────────────────────────────────────────────────
app = Flask(__name__)
CORS(app, origins="*")

# ── Env ───────────────────────────────────────────────────
SUPABASE_URL         = os.environ["SUPABASE_URL"]
SUPABASE_SERVICE_KEY = os.environ["SUPABASE_SERVICE_KEY"]
METAAPI_TOKEN        = os.environ["METAAPI_TOKEN"]
FERNET_KEY           = os.environ["FERNET_KEY"]

# ── Clients ───────────────────────────────────────────────
sb: Client = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY)
fernet = Fernet(FERNET_KEY.encode())

# ── Connection pool ───────────────────────────────────────
_connections: dict = {}
_pool_lock = threading.Lock()


# ══════════════════════════════════════════════════════════
# HELPERS
# ══════════════════════════════════════════════════════════

def encrypt(text: str) -> str:
    return fernet.encrypt(text.encode()).decode()


def decrypt(token: str) -> str:
    return fernet.decrypt(token.encode()).decode()


def require_auth(f):
    """Verify Supabase JWT and attach user_id to request."""
    @wraps(f)
    def decorated(*args, **kwargs):
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return jsonify({"error": "Missing token"}), 401
        jwt = auth.split(" ", 1)[1]
        try:
            resp = sb.auth.get_user(jwt)
            if not resp or not resp.user:
                return jsonify({"error": "Invalid token"}), 401
            request.user_id = resp.user.id
        except Exception as e:
            log.warning("Auth failed: %s", e)
            return jsonify({"error": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated


def run_async(coro):
    """Run an async coroutine safely from a sync Flask route."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


async def get_or_create_connection(meta_account_id: str):
    """
    Return a live MetaAPI RPC connection.
    Reuses cached connection if healthy, reconnects if dropped.
    """
    with _pool_lock:
        cached = _connections.get(meta_account_id)

    if cached:
        try:
            conn = cached["connection"]
            if conn.terminal_state.connected:
                log.info("Reusing cached connection for %s", meta_account_id)
                return cached["api"], conn
        except Exception:
            pass
        log.info("Cached connection dropped for %s, reconnecting", meta_account_id)

    api = MetaApi(METAAPI_TOKEN)
    account = await api.metatrader_account_api.get_account(meta_account_id)

    if account.state not in ("DEPLOYED", "DEPLOYING"):
        await account.deploy()

    await account.wait_connected()
    connection = account.get_rpc_connection()
    await connection.connect()
    await connection.wait_synchronized()

    with _pool_lock:
        _connections[meta_account_id] = {"api": api, "connection": connection}

    log.info("New connection established for %s", meta_account_id)
    return api, connection


def execute_trade_background(user_id: str, meta_account_id: str,
                              action: str, symbol: str, volume: float):
    """
    Runs in a background thread.
    Executes the trade and logs the result to Supabase.
    TradingView already got its 200 OK — this runs independently.
    """
    log_row = {
        "user_id": user_id,
        "symbol":  symbol,
        "action":  action,
        "volume":  volume,
        "status":  "failed",
        "ticket":  None,
        "profit":  None,
        "error":   None,
        "time":    datetime.utcnow().strftime("%d %b %H:%M"),
    }

    async def _execute():
        _, conn = await get_or_create_connection(meta_account_id)
        if action == "buy":
            return await conn.create_market_buy_order(symbol, volume)
        else:
            return await conn.create_market_sell_order(symbol, volume)

    try:
        result = run_async(_execute())
        ticket = result.get("orderId") or result.get("positionId") or "ok"
        log_row["status"] = "open"
        log_row["ticket"] = str(ticket)
        log.info("Trade OK: %s %s %s | ticket %s | user %s",
                 action, symbol, volume, ticket, user_id)
    except Exception as e:
        log_row["error"] = str(e)[:250]
        log.error("Trade FAILED: %s %s | user %s | %s", action, symbol, user_id, e)
        with _pool_lock:
            _connections.pop(meta_account_id, None)

    try:
        sb.table("trade_logs").insert(log_row).execute()
    except Exception as e:
        log.error("Failed to log trade: %s", e)


# ══════════════════════════════════════════════════════════
# ROUTES
# ══════════════════════════════════════════════════════════

@app.route("/health", methods=["GET"])
def health():
    """UptimeRobot pings this every 5 min to keep Render awake."""
    return jsonify({"status": "ok", "time": datetime.utcnow().isoformat()})


@app.route("/connect-fbs", methods=["POST"])
@require_auth
def connect_fbs():
    body     = request.get_json(silent=True) or {}
    account  = str(body.get("account", "")).strip()
    password = str(body.get("password", "")).strip()
    server   = str(body.get("server", "FBS-Real")).strip()

    if not account or not password:
        return jsonify({"error": "Account number and password required"}), 400

    async def _connect():
        api = MetaApi(METAAPI_TOKEN)
        mt_account = await api.metatrader_account_api.create_account({
            "name":     f"67Fox-{account}",
            "type":     "cloud",
            "login":    account,
            "password": password,
            "server":   server,
            "platform": "mt5",
            "magic":    67000,
        })
        return mt_account.id

    try:
        meta_account_id = run_async(_connect())
    except Exception as e:
        log.error("MetaAPI connect error: %s", e)
        msg = str(e).lower()
        if "invalid" in msg or "credentials" in msg or "login" in msg:
            return jsonify({"error": "Wrong account number or password. Check and try again."}), 400
        return jsonify({"error": "Could not connect to FBS. Try again in a moment."}), 500

    sb.table("fbs_accounts").upsert({
        "user_id":          request.user_id,
        "fbs_account":      account,
        "fbs_server":       server,
        "fbs_password_enc": encrypt(password),
        "meta_account_id":  meta_account_id,
        "connected":        True,
        "updated_at":       datetime.utcnow().isoformat(),
    }, on_conflict="user_id").execute()

    log.info("FBS connected: user=%s account=%s", request.user_id, account)
    return jsonify({"ok": True})


@app.route("/account-status", methods=["GET"])
@require_auth
def account_status():
    result = sb.table("fbs_accounts") \
        .select("fbs_account, fbs_server, connected") \
        .eq("user_id", request.user_id) \
        .maybe_single() \
        .execute()

    if not result.data:
        return jsonify({"connected": False})

    row = result.data
    return jsonify({
        "connected": row.get("connected", False),
        "account":   row.get("fbs_account"),
        "server":    row.get("fbs_server"),
    })


@app.route("/webhook/<user_id>", methods=["POST"])
def webhook(user_id: str):
    """
    TradingView POSTs here when an alert fires.
    Expected JSON: {"action":"buy"|"sell","symbol":"EURUSD","volume":0.01}
    Returns 200 immediately. Trade runs in background thread.
    """
    body   = request.get_json(silent=True) or {}
    action = str(body.get("action", "")).lower()
    symbol = str(body.get("symbol", "")).upper().strip()
    volume = float(body.get("volume", 0.01))

    if action not in ("buy", "sell"):
        return jsonify({"error": "action must be buy or sell"}), 400
    if not symbol:
        return jsonify({"error": "symbol is required"}), 400
    if volume <= 0 or volume > 100:
        return jsonify({"error": "volume must be between 0 and 100"}), 400

    result = sb.table("fbs_accounts") \
        .select("meta_account_id") \
        .eq("user_id", user_id) \
        .eq("connected", True) \
        .maybe_single() \
        .execute()

    if not result.data:
        log.warning("Webhook: no account for user %s", user_id)
        return jsonify({"error": "No connected FBS account"}), 404

    meta_account_id = result.data["meta_account_id"]

    thread = threading.Thread(
        target=execute_trade_background,
        args=(user_id, meta_account_id, action, symbol, volume),
        daemon=True
    )
    thread.start()

    log.info("Webhook received: %s %s %s | user %s", action, symbol, volume, user_id)
    return jsonify({"ok": True, "message": "Signal received"}), 200


@app.route("/trades", methods=["GET"])
@require_auth
def trades():
    result = sb.table("trade_logs") \
        .select("*") \
        .eq("user_id", request.user_id) \
        .order("created_at", desc=True) \
        .limit(50) \
        .execute()

    return jsonify({"trades": result.data or []})


# ══════════════════════════════════════════════════════════
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, threaded=True)