# -*- coding: utf-8 -*-
import asyncio
import gzip
import json
import uuid
import logging
import os
import time
from collections import deque
from datetime import datetime, timedelta
from typing import Any

import aiohttp
import pandas as pd
import ta
import websockets
import uvicorn
from websockets.exceptions import ConnectionClosed
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from aiogram import Bot, Dispatcher, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import (
    BotCommand,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    CallbackQuery,
)

from dotenv import load_dotenv

load_dotenv()

# --- КОНФИГУРАЦИЯ (читается из .env или переменных окружения платформы) ---
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
PORT        = int(os.getenv("PORT", "8000"))                       # Порт веб-интерфейса (платформы передают свой)
DISABLE_WEB = os.getenv("DISABLE_WEB", "").lower() in ("1", "true", "yes")
WEB_URL     = os.getenv("WEB_URL") or f"http://127.0.0.1:{PORT}"   # Публичный URL: кнопка графика + self-ping

# Валидация конфига: падаем сразу и с понятным сообщением,
# а не с невнятным traceback'ом на удалённом сервере
if not TELEGRAM_TOKEN:
    raise SystemExit("Ошибка запуска: не задан TELEGRAM_TOKEN (.env или переменные окружения)")
if not os.getenv("USER_ID"):
    raise SystemExit("Ошибка запуска: не задан USER_ID (ваш Telegram ID)")
try:
    USER_ID = int(os.getenv("USER_ID"))
except ValueError:
    raise SystemExit("Ошибка запуска: USER_ID должен быть числом (ваш Telegram ID)")

QUICK_THRESHOLD = 0.005                     # Скачок цены за окно детектора
PUMP_WINDOW_SEC = 60                        # Окно пампа: сравнение с ценой N секунд назад
PRICE_HISTORY_TTL_SEC = 180                 # Сколько истории цен хранить (>= окна)
TRIGGER_COOLDOWN_SEC = 60                   # Пауза между запусками анализа одного символа
MIN_VOLUME_USDT = 2_000_000                 # Минимальный объем за 24ч
CONCURRENCY     = 2                         # Лимит одновременных анализов

SMC_LOOKBACK = 30                           # Глубина поиска свингов
SMC_SWEEP_BARS = 20                         # Свечей для поиска снятой ликвидности
SMC_BOS_BARS = 10                           # Свечей для подтверждения BOS
SMC_OB_LOOKBACK = 10                        # Свечей для поиска Order Block

INDICATOR_SCORE_THRESHOLD = 5               # Минимальный вес индикаторов
MIN_RR_RATIO = 1.0                          # Минимальный R/R для входа

BINGX_WS_URL = "wss://open-api-swap.bingx.com/swap-market"
BINGX_BASE   = "https://open-api.bingx.com"
STATS_FILE   = "stats.json"                 # Файл для сохранения статистики

# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("signals.log", encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

LAST_SIGNALS: dict[str, datetime] = {}
PRICE_HISTORY: dict[str, deque] = {}    # symbol -> deque[(ts, price)] — история для детектора пампа
LAST_ANALYSIS: dict[str, float] = {}    # symbol -> ts последнего запуска анализа
analysis_semaphore = asyncio.Semaphore(CONCURRENCY)
BOT_RUNNING = True
SESSION_START_TIME = datetime.now()
LAST_SIGNAL_TIME = None

bot = Bot(TELEGRAM_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
app = FastAPI()


# ============================================================
# ТРЕКЕР СИГНАЛОВ (С СОХРАНЕНИЕМ В ФАЙЛ)
# ============================================================
class SignalTracker:
    def __init__(self):
        self.active_signals = {}
        self.global_stats = self._load_stats()
        self.session_stats = {"total": 0, "win": 0, "loss": 0, "pending": 0, "total_pnl_r": 0.0}

    def _load_stats(self) -> dict:
        if os.path.exists(STATS_FILE):
            try:
                with open(STATS_FILE, 'r', encoding='utf-8') as f:
                    return json.load(f)
            except Exception as e:
                logger.error(f"Ошибка загрузки статистики: {e}")
        return {"total": 0, "win": 0, "loss": 0, "pending": 0, "total_pnl_r": 0.0}

    def _save_stats(self):
        try:
            with open(STATS_FILE, 'w', encoding='utf-8') as f:
                json.dump(self.global_stats, f)
        except Exception as e:
            logger.error(f"Ошибка сохранения статистики: {e}")

    def has_active_signal(self, symbol: str) -> bool:
        return symbol in self.active_signals and self.active_signals[symbol]["status"] == "ACTIVE"

    def add_signal(self, symbol: str, direction: str, entry: float, tp1: float, tp2: float, tp3: float, stop: float):
        self.active_signals[symbol] = {
            "direction": direction,
            "entry": entry,
            "tp1": tp1,
            "tp2": tp2,
            "tp3": tp3,
            "stop": stop,
            "tp1_hit": False,
            "tp2_hit": False,
            "time": datetime.now(),
            "status": "ACTIVE"
        }
        self.global_stats["total"] += 1
        self.global_stats["pending"] += 1
        self.session_stats["total"] += 1
        self.session_stats["pending"] += 1
        self._save_stats()
        logger.info(f"Трекер: добавлен сигнал {symbol} ({direction})")

    def update_price(self, symbol: str, current_price: float):
        if symbol not in self.active_signals:
            return
        sig = self.active_signals[symbol]
        if sig["status"] != "ACTIVE":
            return
        is_up = sig["direction"] == "UP"

        # Проверка безубытка (после TP1)
        if sig["tp1_hit"] and ((is_up and current_price <= sig["entry"]) or (not is_up and current_price >= sig["entry"])):
            sig["status"] = "WIN"
            self._close_trade("WIN (BE)", 0.5)
            asyncio.create_task(bot.send_message(USER_ID, f"🔄 <b>{symbol}</b>: Возврат к входу. Стоп в безубытке (+0.5R)"))
            return

        # Проверка стопа (до TP1)
        if (is_up and current_price <= sig["stop"]) or (not is_up and current_price >= sig["stop"]):
            sig["status"] = "LOSS"
            self._close_trade("LOSS", -1.0)
            asyncio.create_task(bot.send_message(USER_ID, f"❌ <b>{symbol}</b>: Сработал стоп-лосс (-1.0R)"))
            return

        # Проверка тейков
        if not sig["tp1_hit"] and ((is_up and current_price >= sig["tp1"]) or (not is_up and current_price <= sig["tp1"])):
            sig["tp1_hit"] = True
            asyncio.create_task(bot.send_message(USER_ID, f"🎯 <b>{symbol}</b>: TP1 достигнут! Закрыто 50%. Стоп в безубыток."))
        elif sig["tp1_hit"] and not sig["tp2_hit"] and ((is_up and current_price >= sig["tp2"]) or (not is_up and current_price <= sig["tp2"])):
            sig["tp2_hit"] = True
            asyncio.create_task(bot.send_message(USER_ID, f"🎯 <b>{symbol}</b>: TP2 достигнут! Закрыто 30%."))
        elif sig["tp2_hit"] and ((is_up and current_price >= sig["tp3"]) or (not is_up and current_price <= sig["tp3"])):
            sig["status"] = "WIN"
            self._close_trade("WIN", 1.35)
            asyncio.create_task(bot.send_message(USER_ID, f"✅ <b>{symbol}</b>: TP3 достигнут! Сделка закрыта (+1.35R)"))

    def _close_trade(self, status: str, pnl_r: float):
        if status.startswith("WIN"):
            self.global_stats["win"] += 1
            self.session_stats["win"] += 1
        else:
            self.global_stats["loss"] += 1
            self.session_stats["loss"] += 1
        self.global_stats["pending"] -= 1
        self.session_stats["pending"] -= 1
        self.global_stats["total_pnl_r"] += pnl_r
        self.session_stats["total_pnl_r"] += pnl_r
        self._save_stats()

    def get_stats_text(self) -> str:
        g = self.global_stats
        s = self.session_stats
        g_wr = (g["win"] / (g["win"] + g["loss"]) * 100) if (g["win"] + g["loss"]) > 0 else 0
        s_wr = (s["win"] / (s["win"] + s["loss"]) * 100) if (s["win"] + s["loss"]) > 0 else 0

        return (
            f"🏆 <b>СТАТИСТИКА ЗА ВСЁ ВРЕМЯ</b>\n"
            f"Всего: {g['total']} | ✅ {g['win']} | ❌ {g['loss']}\n"
            f"Винрейт: <b>{g_wr:.1f}%</b> | PnL: <b>{g['total_pnl_r']:+.2f} R</b>\n\n"
            f"📈 <b>ЗА СЕССИЮ (с {SESSION_START_TIME.strftime('%H:%M')})</b>\n"
            f"Всего: {s['total']} | ✅ {s['win']} | ❌ {s['loss']}\n"
            f"Винрейт: <b>{s_wr:.1f}%</b> | PnL: <b>{s['total_pnl_r']:+.2f} R</b>"
        )


tracker = SignalTracker()


# ============================================================
# ВЕБ-ИНТЕРФЕЙС (HTML С ИНТЕРАКТИВНЫМ ГРАФИКОМ)
# ============================================================
HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>График {symbol}</title>
    <script src="https://unpkg.com/lightweight-charts@4.2.3/dist/lightweight-charts.standalone.production.js"></script>
    <style>
        body {{ background: #131722; color: white; font-family: Arial; margin: 0; padding: 10px; }}
        #chart {{ width: 100%; height: 60vh; }}
        .info {{ background: #1e222d; padding: 10px; border-radius: 5px; margin-top: 10px; }}
        .tp {{ color: #00ff00; }} .sl {{ color: #ff0000; }}
    </style>
</head>
<body>
    <h2>{symbol} (5m)</h2>
    <div id="chart"></div>
    <div class="info">
        <p>Вход: <b>${entry}</b></p>
        <p class="tp">TP1 (50%): ${tp1} | TP2 (30%): ${tp2} | TP3 (20%): ${tp3}</p>
        <p class="sl">Стоп: ${stop}</p>
    </div>
    <script>
        const chart = LightweightCharts.createChart(document.getElementById('chart'), {{
            layout: {{ backgroundColor: '#131722', textColor: '#d1d4dc' }},
            grid: {{ vertLines: {{ color: '#2a2e39' }}, horzLines: {{ color: '#2a2e39' }} }},
        }});
        const candleSeries = chart.addCandlestickSeries();
        candleSeries.setData({candles});
        
        const lines = [
            {{ price: {entry}, color: 'blue', title: 'Entry' }},
            {{ price: {tp1}, color: 'green', title: 'TP1' }},
            {{ price: {tp2}, color: 'green', title: 'TP2' }},
            {{ price: {tp3}, color: 'green', title: 'TP3' }},
            {{ price: {stop}, color: 'red', title: 'Stop' }}
        ];
        lines.forEach(l => {{
            candleSeries.createPriceLine({{ price: l.price, color: l.color, lineWidth: 2, lineStyle: 2, title: l.title }});
        }});
    </script>
</body>
</html>
"""

@app.get("/chart/{symbol}", response_class=HTMLResponse)
async def get_chart(symbol: str, entry: float, tp1: float, tp2: float, tp3: float, stop: float):
    async with aiohttp.ClientSession() as session:
        df = await get_klines(session, symbol, "5m", 100)
        if df is None:
            return "Ошибка загрузки данных"
    candles = [{"time": int(row['time'] / 1000), "open": row['open'], "high": row['high'], "low": row['low'], "close": row['close']} for _, row in df.iterrows()]
    return HTML_TEMPLATE.format(symbol=symbol, entry=entry, tp1=tp1, tp2=tp2, tp3=tp3, stop=stop, candles=json.dumps(candles))


@app.get("/")
async def health():
    """Health-check для платформ деплоя: пингуется рутовый URL."""
    return {"status": "ok"}


# ============================================================
# SMC СТРАТЕГИЯ
# ============================================================
class FullSMCStrategy:
    @staticmethod
    def detect_liquidity_sweep(df: pd.DataFrame, is_up: bool) -> dict | None:
        if len(df) < SMC_LOOKBACK:
            return None
        # Окно БЕЗ текущей свечи: иначе min/max включает её low/high
        # и условие прокола (current < swing) никогда не выполнится
        recent = df.iloc[-(SMC_SWEEP_BARS + 1):-1]
        current = df.iloc[-1]
        
        if is_up:
            swing_low = recent['low'].min()
            if current['low'] < swing_low and current['close'] > swing_low:
                return {"type": "sweep_low", "level": swing_low, "desc": f"Снятие ликвидности снизу (прокол ${swing_low:.6g})"}
        else:
            swing_high = recent['high'].max()
            if current['high'] > swing_high and current['close'] < swing_high:
                return {"type": "sweep_high", "level": swing_high, "desc": f"Снятие ликвидности сверху (прокол ${swing_high:.6g})"}
        return None
    
    @staticmethod
    def detect_bos(df: pd.DataFrame, is_up: bool, sweep_level: float) -> bool:
        if len(df) < SMC_BOS_BARS + 2:
            return False
        recent = df.iloc[-SMC_BOS_BARS:]
        current_close = df['close'].iloc[-1]
        if is_up:
            return current_close > recent['high'].iloc[:-1].max()
        else:
            return current_close < recent['low'].iloc[:-1].min()
    
    @staticmethod
    def find_order_block(df: pd.DataFrame, is_up: bool, sweep_level: float) -> dict | None:
        if len(df) < SMC_OB_LOOKBACK + 2:
            return None
        recent = df.iloc[-SMC_OB_LOOKBACK:]
        
        if is_up:
            for i in range(len(recent) - 2, 0, -1):
                candle = recent.iloc[i]
                if candle['close'] < candle['open']:
                    return {"type": "bullish_ob", "low": candle['low'], "high": candle['high'], "desc": f"Бычий OB: ${candle['low']:.6g} - ${candle['high']:.6g}"}
        else:
            for i in range(len(recent) - 2, 0, -1):
                candle = recent.iloc[i]
                if candle['close'] > candle['open']:
                    return {"type": "bearish_ob", "low": candle['low'], "high": candle['high'], "desc": f"Медвежий OB: ${candle['low']:.6g} - ${candle['high']:.6g}"}
        return None
    
    @staticmethod
    def check_full_setup(df_entry: pd.DataFrame, df_htf: pd.DataFrame, is_up: bool) -> dict | None:
        htf_bias = "N/A"
        if df_htf is not None and len(df_htf) >= 50:
            ema50 = ta.trend.EMAIndicator(df_htf['close'], window=50).ema_indicator().iloc[-1]
            htf_bias = "UP" if df_htf['close'].iloc[-1] > ema50 else "DOWN"
            if is_up and htf_bias == "DOWN":
                return None
            if not is_up and htf_bias == "UP":
                return None
        
        sweep = FullSMCStrategy.detect_liquidity_sweep(df_entry, is_up)
        if not sweep:
            return None
        if not FullSMCStrategy.detect_bos(df_entry, is_up, sweep["level"]):
            return None
        ob = FullSMCStrategy.find_order_block(df_entry, is_up, sweep["level"])
        if not ob:
            return None
        
        return {"sweep": sweep, "ob": ob, "htf_bias": htf_bias}


# ============================================================
# ИНДИКАТОРНАЯ СТРАТЕГИЯ
# ============================================================
async def check_indicator_strategy(df_5m: pd.DataFrame, is_up: bool) -> dict | None:
    rsi = ta.momentum.RSIIndicator(df_5m['close'], window=14).rsi().iloc[-1]
    ema9 = ta.trend.EMAIndicator(df_5m['close'], window=9).ema_indicator().iloc[-1]
    ema21 = ta.trend.EMAIndicator(df_5m['close'], window=21).ema_indicator().iloc[-1]
    
    macd_obj = ta.trend.MACD(df_5m['close'], window_slow=26, window_fast=12, window_sign=9)
    macd = macd_obj.macd().iloc[-1]
    macd_sig = macd_obj.macd_signal().iloc[-1]

    bb_mid = ta.volatility.BollingerBands(df_5m['close'], window=20, window_dev=2).bollinger_mavg().iloc[-1]
    avg_vol = df_5m['volume'].rolling(window=20).mean().iloc[-1]
    vol_ratio = df_5m['volume'].iloc[-1] / avg_vol if avg_vol > 0 else 0

    sar_obj = ta.trend.PSARIndicator(high=df_5m['high'], low=df_5m['low'], close=df_5m['close'], step=0.02, max_step=0.2)
    sar = sar_obj.psar().iloc[-1]
    adx_obj = ta.trend.ADXIndicator(high=df_5m['high'], low=df_5m['low'], close=df_5m['close'], window=14)
    adx = adx_obj.adx().iloc[-1]

    score = 0
    details = []

    if ema9 > ema21:
        if is_up:
            score += 2
            details.append("EMA: Бычий (+2)")
    else:
        if not is_up:
            score += 2
            details.append("EMA: Медвежий (+2)")

    if vol_ratio > 1.5:
        if is_up:
            score += 2
            details.append(f"Объем: x{vol_ratio:.1f} (+2)")
        else:
            score += 2
            details.append(f"Объем: x{vol_ratio:.1f} (+2)")
    else:
        details.append(f"Объем: x{vol_ratio:.1f} (0)")

    if sar < df_5m['close'].iloc[-1]:
        if is_up:
            score += 2
            details.append("SAR: Под ценой (+2)")
    else:
        if not is_up:
            score += 2
            details.append("SAR: Над ценой (+2)")

    if adx > 25:
        score += 1
        details.append(f"ADX: {adx:.1f} (Сильный) (+1)")
    else:
        details.append(f"ADX: {adx:.1f} (Слабый) (0)")

    if is_up and rsi > 50:
        score += 1
        details.append(f"RSI: {rsi:.1f} (+1)")
    elif not is_up and rsi < 50:
        score += 1
        details.append(f"RSI: {rsi:.1f} (+1)")
    else:
        details.append(f"RSI: {rsi:.1f} (0)")

    if macd > macd_sig:
        if is_up:
            score += 1
            details.append("MACD: Бычий (+1)")
    else:
        if not is_up:
            score += 1
            details.append("MACD: Медвежий (+1)")

    if df_5m['close'].iloc[-1] > bb_mid:
        if is_up:
            score += 1
            details.append("BB: Выше середины (+1)")
    else:
        if not is_up:
            score += 1
            details.append("BB: Ниже середины (+1)")

    return {"score": score, "details": details}


# ============================================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ============================================================
async def get_all_tickers(session: aiohttp.ClientSession) -> dict[str, dict]:
    url = f"{BINGX_BASE}/openApi/swap/v2/quote/ticker"
    try:
        async with session.get(url) as r:
            r.raise_for_status()
            data = await r.json()
        tickers = {}
        for item in data.get("data", []):
            if item["symbol"].endswith("-USDT"):
                vol = float(item.get("quoteVolume", 0))
                if vol >= MIN_VOLUME_USDT:
                    tickers[item["symbol"]] = {"price": float(item["lastPrice"]), "vol": vol}
        return tickers
    except Exception as e:
        logger.error(f"Ошибка получения тикеров: {e}")
        return {}


async def get_klines(session: aiohttp.ClientSession, symbol: str, interval: str = "5m", limit: int = 100) -> pd.DataFrame | None:
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    try:
        await asyncio.sleep(0.2)
        async with session.get(f"{BINGX_BASE}/openApi/swap/v3/quote/klines", params=params) as r:
            r.raise_for_status()
            data = await r.json()
        rows = data.get("data") or []
        if len(rows) < 30:
            return None
        df = pd.DataFrame(rows, columns=['time', 'open', 'high', 'low', 'close', 'volume'])
        for col in ['open', 'high', 'low', 'close', 'volume']:
            df[col] = df[col].astype(float)
        return df
    except Exception:
        return None


async def get_realtime_price(session: aiohttp.ClientSession, symbol: str) -> float | None:
    url = f"{BINGX_BASE}/openApi/swap/v2/quote/ticker"
    params = {"symbol": symbol}
    try:
        async with session.get(url, params=params) as r:
            r.raise_for_status()
            data = await r.json()
        if data.get("data"):
            return float(data["data"]["lastPrice"])
    except Exception:
        pass
    return None


# ============================================================
# ОБРАБОТКА СИМВОЛА
# ============================================================
async def process_symbol(session: aiohttp.ClientSession, symbol: str, quick_change: float):
    global LAST_SIGNAL_TIME
    if not BOT_RUNNING:
        return
    if tracker.has_active_signal(symbol):
        return
    if symbol in LAST_SIGNALS and datetime.now() - LAST_SIGNALS[symbol] < timedelta(minutes=30):
        return

    async with analysis_semaphore:
        df_5m = await get_klines(session, symbol, "5m", 100)
        df_15m = await get_klines(session, symbol, "15m", 50)
        df_1h = await get_klines(session, symbol, "1h", 50)
        if df_5m is None:
            return

    is_up = quick_change > 0
    messages_to_send = []

    real_price = await get_realtime_price(session, symbol)
    if real_price is None:
        return

    if abs(real_price - df_5m['close'].iloc[-1]) / df_5m['close'].iloc[-1] > 0.01:
        df_5m.loc[df_5m.index[-1], 'close'] = real_price
        df_5m.loc[df_5m.index[-1], 'high'] = max(df_5m['high'].iloc[-1], real_price)
        df_5m.loc[df_5m.index[-1], 'low'] = min(df_5m['low'].iloc[-1], real_price)

    def get_trend(df: pd.DataFrame) -> str:
        if df is None or len(df) < 20:
            return "UNKNOWN"
        ema20 = ta.trend.EMAIndicator(df['close'], window=20).ema_indicator().iloc[-1]
        return "UP" if df['close'].iloc[-1] > ema20 else "DOWN"

    trend_5m = get_trend(df_5m)
    trend_15m = get_trend(df_15m)
    trend_1h = get_trend(df_1h)
    mtf_sync = (trend_5m == trend_15m == trend_1h)

    atr = ta.volatility.AverageTrueRange(high=df_5m['high'], low=df_5m['low'], close=df_5m['close'], window=14).average_true_range().iloc[-1]
    
    stop_price = real_price - (atr * 1.5) if is_up else real_price + (atr * 1.5)
    risk_pct = abs(real_price - stop_price) / real_price * 100

    tp1 = real_price + (atr * 1.5) if is_up else real_price - (atr * 1.5)
    tp2 = real_price + (atr * 2.25) if is_up else real_price - (atr * 2.25)
    tp3 = real_price + (atr * 3.0) if is_up else real_price - (atr * 3.0)

    profit_pct_1 = abs(real_price - tp1) / real_price * 100
    rr_ratio_1 = profit_pct_1 / risk_pct if risk_pct > 0 else 0

    if rr_ratio_1 < MIN_RR_RATIO:
        return

    # SMC
    smc_result = FullSMCStrategy.check_full_setup(df_5m, df_1h, is_up)
    if smc_result:
        tracker.add_signal(symbol, "UP" if is_up else "DOWN", real_price, tp1, tp2, tp3, stop_price)
        link = f"{WEB_URL}/chart/{symbol}?entry={real_price}&tp1={tp1}&tp2={tp2}&tp3={tp3}&stop={stop_price}"
        smc_text = (
            f"🧠 <b>ПОЛНАЯ SMC МОДЕЛЬ</b> 🧠\n"
            f"Монета: <b>{symbol}</b>\n"
            f"Скачок: <b>{quick_change * 100:+.2f}%</b>\n"
            f"Цена: <code>${real_price:.6g}</code>\n"
            f"———————\n"
            f"✅ {smc_result['sweep']['desc']}\n"
            f"✅ BOS подтверждён\n"
            f"✅ {smc_result['ob']['desc']}\n"
            f"———————\n"
            f"🎯 Цель 1 (1:1, 50%): <code>${tp1:.6g}</code>\n"
            f"🎯 Цель 2 (1:1.5, 30%): <code>${tp2:.6g}</code>\n"
            f"🎯 Цель 3 (1:2, 20%): <code>${tp3:.6g}</code>\n"
            f"🛑 Риск: <code>${stop_price:.6g}</code> (-{risk_pct:.2f}%)\n"
            f"🌍 MTF: {'✅' if mtf_sync else '⚠️'}"
        )
        messages_to_send.append((smc_text, link))

    # Индикаторы: проверяем только если SMC-сетап не найден,
    # иначе сделка зарегистрируется дважды и сломает статистику (pending)
    ind_result = None if smc_result else await check_indicator_strategy(df_5m, is_up)
    if ind_result:
        required_score = 5 if mtf_sync else 9
        if ind_result['score'] >= required_score:
            tracker.add_signal(symbol, "UP" if is_up else "DOWN", real_price, tp1, tp2, tp3, stop_price)
            link = f"{WEB_URL}/chart/{symbol}?entry={real_price}&tp1={tp1}&tp2={tp2}&tp3={tp3}&stop={stop_price}"
            direction = "📈 РОСТ" if is_up else "📉 ПАДЕНИЕ"
            color = "🟢" if is_up else "🔴"
            ind_text = (
                f"{direction} <b>{symbol}</b> {color}\n"
                f"<b>📊 СТРАТЕГИЯ ИНДИКАТОРОВ</b>\n"
                f"Скачок: <b>{quick_change * 100:+.2f}%</b>\n"
                f"Цена: <code>${real_price:.6g}</code>\n"
                f"———————\n"
                f"🎯 Цель 1 (1:1, 50%): <code>${tp1:.6g}</code>\n"
                f"🎯 Цель 2 (1:1.5, 30%): <code>${tp2:.6g}</code>\n"
                f"🎯 Цель 3 (1:2, 20%): <code>${tp3:.6g}</code>\n"
                f"🛑 Риск: <code>${stop_price:.6g}</code> (-{risk_pct:.2f}%)\n"
                f"🌍 MTF: {'✅' if mtf_sync else '⚠️'}\n"
                f"———————\n"
                f"Вес: <b>{ind_result['score']}/10</b>\n" + "\n".join(ind_result['details'])
            )
            messages_to_send.append((ind_text, link))

    if messages_to_send:
        LAST_SIGNALS[symbol] = datetime.now()
        LAST_SIGNAL_TIME = datetime.now()
        for msg, url in messages_to_send:
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="📈 Открыть график", url=url)]
            ])
            try:
                await bot.send_message(USER_ID, msg, reply_markup=keyboard, parse_mode=ParseMode.HTML)
            except Exception as e:
                logger.error(f"Ошибка Telegram: {e}")


# ============================================================
# КОМАНДЫ
# ============================================================
@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    global BOT_RUNNING, SESSION_START_TIME
    BOT_RUNNING = True
    SESSION_START_TIME = datetime.now()
    tracker.session_stats = {"total": 0, "win": 0, "loss": 0, "pending": 0, "total_pnl_r": 0.0}
    # Сброс истории цен: первый тик после паузы не должен выглядеть пампом
    reset_pump_detector()
    
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Статистика", callback_data="stats")]
    ])
    await message.answer("▶️ Бот запущен. Новая сессия начата.", reply_markup=keyboard)


@dp.message(Command("stats"))
async def cmd_stats(message: types.Message):
    await message.answer(tracker.get_stats_text(), parse_mode=ParseMode.HTML)


@dp.message(Command("stop"))
async def cmd_stop(message: types.Message):
    global BOT_RUNNING
    BOT_RUNNING = False
    await message.answer("🛑 Мониторинг остановлен.")


@dp.callback_query(lambda c: c.data == "stats")
async def cb_stats(callback: CallbackQuery):
    await callback.message.answer(tracker.get_stats_text(), parse_mode=ParseMode.HTML)
    await callback.answer()


# ============================================================
# ДЕТЕКТОР ПАМПА (СКОЛЬЗЯЩЕЕ ОКНО)
# ============================================================
def reset_pump_detector():
    """Сброс истории цен. Без него после реконнекта или паузы /start
    гэп в цене даст ложный «памп» по всем сместившимся парам."""
    PRICE_HISTORY.clear()
    LAST_ANALYSIS.clear()


def _reference_price(history: deque, now: float) -> float | None:
    """Цена на начало окна пампа: последний тик старше PUMP_WINDOW_SEC секунд.
    None — история ещё не набралась (сразу после старта/реконнекта)."""
    cutoff = now - PUMP_WINDOW_SEC
    ref = None
    for ts, price in history:
        if ts <= cutoff:
            ref = price
        else:
            break
    return ref


def detect_pump(symbol: str, price: float, session: aiohttp.ClientSession):
    """Сравнивает цену с ценой ~PUMP_WINDOW_SEC секунд назад (скользящее окно),
    а не с предыдущим тиком — иначе плавный памп не заметен, а гэпы дают ложные срабатывания."""
    now = time.time()
    history = PRICE_HISTORY.setdefault(symbol, deque())
    # Дискретизация ~1 тик/сек, чтобы история не разрасталась на ликвидных парах
    if not history or now - history[-1][0] >= 1.0:
        history.append((now, price))
    # Подрезаем устаревшую историю
    ttl_cutoff = now - PRICE_HISTORY_TTL_SEC
    while history and history[0][0] < ttl_cutoff:
        history.popleft()

    # Пауза между запусками анализа одного символа: без неё памп
    # плодит задачу анализа на каждом тике
    if now - LAST_ANALYSIS.get(symbol, 0) < TRIGGER_COOLDOWN_SEC:
        return

    ref_price = _reference_price(history, now)
    if ref_price is None or ref_price <= 0:
        return
    change = (price - ref_price) / ref_price
    if abs(change) >= QUICK_THRESHOLD:
        LAST_ANALYSIS[symbol] = now
        asyncio.create_task(process_symbol(session, symbol, change))


# ============================================================
# WEBSOCKET И ЗАПУСК
# ============================================================
async def websocket_listener(bot: Bot, session: aiohttp.ClientSession, symbols: list[str]):
    subscribe_msgs = [{"id": str(uuid.uuid4()), "reqType": "sub", "dataType": f"{sym}@lastPrice"} for sym in symbols]

    while True:
        try:
            async with websockets.connect(BINGX_WS_URL, max_size=2**24, ping_interval=None, ping_timeout=None) as ws:
                logger.info("Подключено к BingX WebSocket...")
                for i in range(0, len(subscribe_msgs), 100):
                    batch = subscribe_msgs[i:i+100]
                    for msg in batch:
                        await ws.send(json.dumps(msg))
                    await asyncio.sleep(0.5)
                
                async for message in ws:
                    if not BOT_RUNNING:
                        continue
                    try:
                        if isinstance(message, str) and message == "Ping":
                            await ws.send("Pong")
                            continue
                        if isinstance(message, bytes):
                            try:
                                message = gzip.decompress(message).decode('utf-8')
                            except Exception:
                                continue
                        if message == "Ping":
                            await ws.send("Pong")
                            continue
                        
                        data = json.loads(message)
                        if "dataType" in data and "@lastPrice" in data["dataType"]:
                            symbol = data["dataType"].split("@")[0]
                            new_price = float(data["data"]["c"])

                            tracker.update_price(symbol, new_price)
                            detect_pump(symbol, new_price, session)
                    except Exception:
                        pass
                        
        except (ConnectionClosed, OSError) as e:
            logger.warning(f"Связь потеряна. Переподключение...")
            reset_pump_detector()
            await asyncio.sleep(3)
        except Exception as e:
            logger.error(f"Ошибка WebSocket: {e}")
            reset_pump_detector()
            await asyncio.sleep(10)


# ============================================================
# ЗАПУСК
# ============================================================
async def keep_alive():
    """Самопинг публичного URL: на бесплатных платформах (Render ~15 мин,
    Hugging Face ~48 ч) без входящих запросов контейнер засыпает.
    WEB_URL должен вести на публичный адрес, а не на 127.0.0.1."""
    while True:
        await asyncio.sleep(600)
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as s:
                async with s.get(f"{WEB_URL}/") as r:
                    logger.info(f"Keep-alive: HTTP {r.status}")
        except Exception as e:
            logger.warning(f"Keep-alive не прошёл: {e}")


async def main() -> None:
    timeout = aiohttp.ClientTimeout(total=15)
    commands = [
        BotCommand(command="start", description="▶️ Запустить бота"),
        BotCommand(command="stats", description="📊 Статистика"),
        BotCommand(command="stop", description="🛑 Остановить"),
    ]
    await bot.set_my_commands(commands)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        initial_data = await get_all_tickers(session)
        if not initial_data:
            return
        symbols = list(initial_data.keys())
        # Стартовая точка истории цен: детектор начнёт срабатывать
        # через PUMP_WINDOW_SEC, когда наберётся полное окно наблюдения
        now = time.time()
        for sym, info in initial_data.items():
            PRICE_HISTORY[sym] = deque([(now, info["price"])])

        # Запуск Telegram-бота
        asyncio.create_task(dp.start_polling(bot))

        # Веб-сервер: порт из окружения (платформы передают свой), отключается через DISABLE_WEB
        if not DISABLE_WEB:
            asyncio.create_task(uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=PORT)).serve())
            asyncio.create_task(keep_alive())
            logger.info(f"Веб-интерфейс доступен по адресу {WEB_URL}")
        else:
            logger.info("Веб-интерфейс отключён (DISABLE_WEB)")

        # Запуск WebSocket
        await websocket_listener(bot, session, symbols)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Остановлено пользователем.")