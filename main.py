# coding=utf-8
import asyncio
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import requests
import websockets

from keep_alive import keep_alive

# ========= Конфиг =========
WS_URL = "wss://stream.bybit.com/v5/public/linear"  # USDT-перпеты
SUB_CHUNK = 10                                      # размер пачки подписок WS
REFRESH_SYMBOLS_EVERY_MIN = 30                      # как часто обновлять список инструментов
INSTANT_ALERTS = True
MINUTE_SUMMARY = True

# Фильтры (категории):
MIN_CHANGE = {  # минимальный прирост за 1м
    "BTC_ETH": 0.004,    # 0.4%
    "TOP_ALT": 0.005,    # 0.5%
    "MID_ALT": 0.008,    # 0.8%
    "LOW_ALT": 0.015     # 1.5%
}
MIN_TURNOVER = {  # минимальный оборот свечи в USDT
    "BTC_ETH": 1_000_000,
    "TOP_ALT": 300_000,
    "MID_ALT": 100_000,
    "LOW_ALT": 50_000
}
ATR_MULT = {  # множитель к среднему ATR (EMA) за 15 свечей
    "BTC_ETH": 1.2,
    "TOP_ALT": 1.5,
    "MID_ALT": 2.0,
    "LOW_ALT": 2.5
}
ATR_PERIOD = 15  # EMA по high-low

# Телеграм
TG_TOKEN = os.getenv("TG_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "").strip()

# Классификация символов
TOP_ALT = {
    "SOLUSDT", "BNBUSDT", "XRPUSDT", "TONUSDT", "ADAUSDT", "DOGEUSDT",
    "TRXUSDT", "LINKUSDT", "ARBUSDT", "OPUSDT", "APTUSDT", "NEARUSDT"
}
MID_ALT = {
    "ATOMUSDT", "AVAXUSDT", "LTCUSDT", "MATICUSDT", "DOTUSDT", "ALGOUSDT",
    "FILUSDT", "AAVEUSDT", "SUIUSDT", "SEIUSDT", "INJUSDT", "RUNEUSDT"
}

def classify_symbol(symbol: str) -> str:
    if symbol in {"BTCUSDT", "ETHUSDT"}:
        return "BTC_ETH"
    if symbol in TOP_ALT:
        return "TOP_ALT"
    if symbol in MID_ALT:
        return "MID_ALT"
    return "LOW_ALT"

# ========= Утилиты =========
def now_utc():
    return datetime.now(timezone.utc)

def send_tg(text: str):
    if not TG_TOKEN or not TG_CHAT_ID:
        print("TG env missing; skip send")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT_ID, "text": text},
            timeout=10,
        )
    except Exception as e:
        print("TG error:", e)

def http_get(url: str, params: dict, timeout=15, retries=3, backoff=1.5):
    for i in range(retries):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if i == retries - 1:
                raise
            sleep_s = backoff ** (i + 1)
            print(f"HTTP retry {i+1}/{retries} in {sleep_s:.1f}s due to {e}")
            asyncio.run(asyncio.sleep(sleep_s))  # безопасный sleep при вызове из sync контекста
    return None

def fetch_symbols_linear_usdt() -> list[str]:
    """Все линейные USDT-перпеты в статусе Trading, с обработкой пагинации."""
    url = "https://api.bybit.com/v5/market/instruments-info"
    params = {"category": "linear", "limit": 500}
    out = []
    cursor = None
    while True:
        if cursor:
            params["cursor"] = cursor
        data = http_get(url, params)
        res = (data or {}).get("result", {})
        items = res.get("list", []) or []
        for s in items:
            if s.get("quoteCoin") == "USDT" and s.get("status") == "Trading":
                out.append(s.get("symbol"))
        cursor = res.get("nextPageCursor") or res.get("cursor")
        if not cursor:
            break
    symbols = sorted(set(out))
    return symbols

async def ws_subscribe_klines(ws, symbols: list[str]):
    for i in range(0, len(symbols), SUB_CHUNK):
        args = [f"kline.1.{s}" for s in symbols[i:i+SUB_CHUNK]]
        await ws.send(json.dumps({"op": "subscribe", "args": args}))
        await asyncio.sleep(0.25)

# ========= ATR EMA (памяти минимум) =========
class ATRState:
    __slots__ = ("ema", "alpha", "warmup")

    def __init__(self, period: int):
        self.ema = None
        self.alpha = 2 / (period + 1)
        self.warmup = 0

    def update(self, rng: float) -> float:
        if rng is None:
            return self.ema if self.ema is not None else 0.0
        if self.ema is None:
            self.ema = rng
        else:
            self.ema = self.alpha * rng + (1 - self.alpha) * self.ema
        self.warmup = min(self.warmup + 1, ATR_PERIOD)
        return self.ema

    @property
    def ready(self) -> bool:
        return self.warmup >= max(3, ATR_PERIOD // 3)

atr_map: dict[str, ATRState] = defaultdict(lambda: ATRState(ATR_PERIOD))

# ========= Основная логика =========
async def run_bot():
    symbols = fetch_symbols_linear_usdt()
    print(f"Loaded {len(symbols)} symbols")
    pump_list: dict[str, str] = {}
    current_minute = now_utc().replace(second=0, microsecond=0)
    next_symbols_refresh_at = now_utc() + timedelta(minutes=REFRESH_SYMBOLS_EVERY_MIN)

    backoff = 2
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws_subscribe_klines(ws, symbols)
                print("Subscribed. Monitoring...")
                backoff = 2  # сбросить бэкофф после успешного коннекта

                while True:
                    # Периодическое обновление списка символов (новые листинги/делистинги)
                    if now_utc() >= next_symbols_refresh_at:
                        new_symbols = fetch_symbols_linear_usdt()
                        if set(new_symbols) != set(symbols):
                            # Переоткроем соединение, чтобы подписаться заново на актуальный список
                            print(f"Symbols changed: {len(symbols)} -> {len(new_symbols)}. Reconnect to resubscribe.")
                            symbols = new_symbols
                            break
                        next_symbols_refresh_at = now_utc() + timedelta(minutes=REFRESH_SYMBOLS_EVERY_MIN)

                    msg = await ws.recv()
                    try:
                        data = json.loads(msg)
                    except Exception:
                        continue

                    topic = data.get("topic", "")
                    if not topic.startswith("kline.1."):
                        # можно логировать другие служебные сообщения по желанию
                        pass
                    else:
                        # symbol берём из topic
                        symbol = topic.split(".", 2)[2]
                        klines = data.get("data") or []
                        for k in klines:
                            # подтверждённая (закрытая) свеча
                            if str(k.get("confirm")).lower() != "true":
                                continue
                            try:
                                o = float(k["open"])
                                h = float(k["high"])
                                l = float(k["low"])
                                c = float(k["close"])
                                turnover = float(k.get("turnover", 0.0))  # Bybit даёт в quote (USDT)
                            except Exception:
                                continue
                            if o <= 0 or h <= 0 or l <= 0 or c <= 0:
                                continue

                            rng = abs(h - l)
                            atr_val = atr_map[symbol].update(rng)
                            change = (c - o) / o
                            sym_type = classify_symbol(symbol)

                            # Применяем фильтры
                            passes = (
                                change >= MIN_CHANGE[sym_type] and
                                turnover >= MIN_TURNOVER[sym_type] and
                                (atr_map[symbol].ready and change >= (atr_val * ATR_MULT[sym_type]))
                            )

                            if passes:
                                pct = change * 100
                                line = f"{symbol} +{pct:.2f}% | close {c} | turnover ${turnover:,.0f}"
                                pump_list[symbol] = line

                                if INSTANT_ALERTS:
                                    ts = now_utc().strftime("%Y-%m-%d %H:%M UTC")
                                    send_tg(f"🔥 Мгновенный памп ({ts})\n{line}")

                    # Минутная сводка — по смене минуты (UTC)
                    now_floor = now_utc().replace(second=0, microsecond=0)
                    if MINUTE_SUMMARY and now_floor > current_minute:
                        if pump_list:
                            ts = now_floor.strftime("%Y-%m-%d %H:%M UTC")
                            text = "📊 Пампы за 1м (" + ts + "):\n" + "\n".join(pump_list.values())
                            send_tg(text)
                            pump_list.clear()
                        current_minute = now_floor

        except (websockets.ConnectionClosedError, websockets.ConnectionClosedOK) as e:
            print("WS closed, reconnecting:", e)
        except Exception as e:
            print("Run error:", e)

        # Экспоненциальный бэкофф при реконнекте
        print(f"Reconnect in {backoff}s")
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)

def main():
    keep_alive()  # HTTP-эндпоинт под UptimeRobot/Better Uptime
    asyncio.run(run_bot())

if __name__ == "__main__":
    main()
