"""
Student Trading Algorithm Template
===================================
Connect to the exchange simulator, receive market data, and submit orders.

    python student_algorithm.py --host ip:host --scenario normal_market --name your_name --password your_password --secure

YOUR TASK:
    Modify the `decide_order()` method to implement your trading strategy.
"""

import json
import websocket
import threading
import argparse
import time
import requests
import ssl
import urllib3
import statistics
from typing import Dict, Optional, List
from collections import deque

# Suppress SSL warnings for self-signed certificates
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class TradingBot:
    """
    A trading bot that connects to the exchange simulator.
    
    Students should modify the `decide_order()` method to implement their strategy.
    """
    
    def __init__(self, student_id: str, host: str, scenario: str, password: str = None, secure: bool = False):
        self.student_id = student_id
        self.host = host
        self.scenario = scenario
        self.password = password
        self.secure = secure
        
        # Protocol configuration
        self.http_proto = "https" if secure else "http"
        self.ws_proto = "wss" if secure else "ws"
        
        # Session info (set after registration)
        self.token = None
        self.run_id = None
        
        # Trading state - track your position
        self.inventory = 0      # Current position (positive = long, negative = short)
        self.cash_flow = 0.0    # Cumulative cash from trades (negative when buying)
        self.pnl = 0.0          # Mark-to-market PnL (cash_flow + inventory * mid_price)
        self.current_step = 0   # Current simulation step
        self.orders_sent = 0    # Number of orders sent
        
        # Market data
        self.last_bid = 0.0
        self.last_ask = 0.0
        self.last_mid = 0.0
        self.last_spread = 0.0
        self.bid_size = 0
        self.ask_size = 0
        self.bids = []
        self.asks = []
        self.trades = []

        # Risk / limits (contest rules)
        self.base_qty = 100
        self.max_qty = 500
        self.max_inventory = 5000
        self.inventory_buffer = 500  # stay away from hard cap

        # Tick-size inference
        self.tick_size = 0.01
        self.tick_history = deque(maxlen=80)

        # Histories
        self.price_history = deque(maxlen=400)
        self.spread_history = deque(maxlen=200)
        self.flow_history = deque(maxlen=80)        # (buy_vol, sell_vol)
        self.imbalance_history = deque(maxlen=80)   # top-of-book imbalance
        self.return_history = deque(maxlen=200)
        self.best_bid_history = deque(maxlen=60)
        self.best_ask_history = deque(maxlen=60)
        self.book_depth_history = deque(maxlen=60)  # (bid_levels, ask_levels)

        # Smoothed stats / indicators
        self.normal_spread = None
        self.spread_smoothing = 0.10
        self.fair_value = None
        self.fair_value_smoothing = 0.05

        self.volatility = 0.0
        self.vol_smoothing = 0.10
        self.vol_floor = 0.0005
        self.vol_ceiling = 0.008

        self.smoothed_imbalance = 0.0
        self.imbalance_smoothing = 0.20

        # Momentum logic (NORMAL)
        self.momentum_threshold = 0.05  # “1.0 momentum” when move ~= threshold
        self.volatility_lookback = 50
        self.volatility_threshold_for_window = 0.002
        self.min_momentum_window = 20
        self.max_momentum_window = 40
        self.momentum_window = self.min_momentum_window


        self._nm_price_history: list[float] = []
        self._nm_base_qty = 100
        self._nm_max_qty = 500
        self._nm_momentum_threshold = 0.05
        self._nm_volatility_lookback = 50
        self._nm_volatility_threshold = 0.002
        self._nm_min_momentum_window = 20
        self._nm_max_momentum_window = 40
        self._nm_momentum_window = self._nm_min_momentum_window

        self.nm_like_score = 0.0
        self.nm_like = False
        self._nm_like_alpha = 0.05
        self._nm_like_on = 0.72
        self._nm_like_off = 0.55

        # Regime detection + fill/liq tracking
        self.current_regime = "UNKNOWN"
        self.fill_count = 0
        self.last_fill_step = -10**9
        self.fill_steps = deque(maxlen=200)  # store fill steps for fill-rate measures

        # Throttling
        self.base_throttle = 3
        self.current_throttle = 3
        self.last_order_step = -10**9

        # Open orders management (avoid >50 open orders)
        self.open_orders: Dict[str, Dict] = {}
        self.max_open_orders_soft = 40
        
        # WebSocket connections
        self.market_ws = None
        self.order_ws = None
        self.running = True
        self.authenticated = False
        
        # Latency measurement
        self.last_done_time = None          # When we sent DONE
        self.step_latencies = []            # Time between DONE and next market data
        self.order_send_times = {}          # order_id -> time sent
        self.fill_latencies = []            # Time between order and fill
    
    # =========================================================================
    # REGISTRATION - Get a token to start trading
    # =========================================================================
    
    def register(self) -> bool:
        """Register with the server and get an auth token."""
        print(f"[{self.student_id}] Registering for scenario '{self.scenario}'...")
        try:
            url = f"{self.http_proto}://{self.host}/api/replays/{self.scenario}/start"
            headers = {"Authorization": f"Bearer {self.student_id}"}
            if self.password:
                headers["X-Team-Password"] = self.password
            resp = requests.get(
                url,
                headers=headers,
                timeout=10,
                verify=not self.secure  # Disable SSL verification for self-signed certs
            )
            
            if resp.status_code != 200:
                print(f"[{self.student_id}] Registration FAILED: {resp.text}")
                return False
            
            data = resp.json()
            self.token = data.get("token")
            self.run_id = data.get("run_id")
            
            if not self.token or not self.run_id:
                print(f"[{self.student_id}] Missing token or run_id")
                return False
            
            print(f"[{self.student_id}] Registered! Run ID: {self.run_id}")
            return True
            
        except Exception as e:
            print(f"[{self.student_id}] Registration error: {e}")
            return False
    
    # =========================================================================
    # CONNECTION - Connect to WebSocket streams
    # =========================================================================
    
    def connect(self) -> bool:
        """Connect to market data and order entry WebSockets."""
        try:
            # SSL options for self-signed certificates
            sslopt = {"cert_reqs": ssl.CERT_NONE} if self.secure else None
            
            # Market Data WebSocket
            market_url = f"{self.ws_proto}://{self.host}/api/ws/market?run_id={self.run_id}"
            self.market_ws = websocket.WebSocketApp(
                market_url,
                on_message=self._on_market_data,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=lambda ws: print(f"[{self.student_id}] Market data connected")
            )
            
            # Order Entry WebSocket
            order_url = f"{self.ws_proto}://{self.host}/api/ws/orders?token={self.token}&run_id={self.run_id}"
            self.order_ws = websocket.WebSocketApp(
                order_url,
                on_message=self._on_order_response,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=lambda ws: print(f"[{self.student_id}] Order entry connected")
            )
            
            # Start WebSocket threads
            threading.Thread(
                target=lambda: self.market_ws.run_forever(sslopt=sslopt),
                daemon=True
            ).start()
            
            threading.Thread(
                target=lambda: self.order_ws.run_forever(sslopt=sslopt),
                daemon=True
            ).start()
            
            # Wait for connections
            time.sleep(1)
            return True
            
        except Exception as e:
            print(f"[{self.student_id}] Connection error: {e}")
            return False
    
    # =========================================================================
    # MARKET DATA HANDLER - Called when new market data arrives
    # =========================================================================
    
    def _on_market_data(self, ws, message: str):
        """Handle incoming market data snapshot."""
        try:
            recv_time = time.time()
            data = json.loads(message)
            
            # Skip connection confirmation messages
            if data.get("type") == "CONNECTED":
                return
            
            # Measure step latency (time since we sent DONE)
            if self.last_done_time is not None:
                step_latency = (recv_time - self.last_done_time) * 1000  # ms
                self.step_latencies.append(step_latency)
            
            # Extract market data
            self.current_step = data.get("step", 0)
            self.last_bid = data.get("bid", 0.0)
            self.last_ask = data.get("ask", 0.0)
            self.bid_size = int(data.get("bid_size", 0))
            self.ask_size = int(data.get("ask_size", 0))
            self.bids = data.get("bids", []) or []
            self.asks = data.get("asks", []) or []
            self.trades = data.get("trades", []) or []
            
            # Log progress every 500 steps with latency stats
            if self.current_step % 500 == 0 and self.step_latencies:
                avg_lat = sum(self.step_latencies[-100:]) / min(len(self.step_latencies), 100)
                print(f"[{self.student_id}] Step {self.current_step} | Orders: {self.orders_sent} | Inv: {self.inventory} | Avg Latency: {avg_lat:.1f}ms")
            
            # Calculate mid price
            if self.last_bid > 0 and self.last_ask > 0:
                self.last_mid = (self.last_bid + self.last_ask) / 2.0
                self.last_spread = self.last_ask - self.last_bid
            elif self.last_bid > 0:
                self.last_mid = self.last_bid
                self.last_spread = 0.0
            elif self.last_ask > 0:
                self.last_mid = self.last_ask
                self.last_spread = 0.0
            else:
                self.last_mid = 0.0
                self.last_spread = 0.0
            
            # =============================================
            # YOUR STRATEGY LOGIC GOES HERE
            # =============================================

            # Update indicators + regime
            self._update_indicators()
            self._detect_regime()

            # Cancel stale orders (esp for HFT/stress)
            if (not self.nm_like) and self.order_ws and self.order_ws.sock:
                self._cancel_stale_orders()
            
            # Decide orders
            orders = self.decide_orders()
            if orders and self.order_ws and self.order_ws.sock:
                # Reduce self-match errors: if we’re switching side, cancel opposite resting orders
                self._cancel_opposite_side_orders(orders[0]["side"])
                if self.authenticated and len(self.open_orders) < self.max_open_orders_soft:
                    for o in orders:
                        self._send_order(o)

            self._send_done()
            
        except Exception as e:
            print(f"[{self.student_id}] Market data error: {e}")
    
    # =========================================================================
    # YOUR STRATEGY - MODIFY THIS METHOD!
    # =========================================================================

    # =========================================================================
    # INDICATORS
    # =========================================================================

    def _infer_tick_size(self) -> Optional[float]:
        diffs = []

        def add_diff(a: float, b: float):
            d = round(abs(a - b), 6)
            if d > 0:
                diffs.append(d)

        for side_levels in (self.bids, self.asks):
            for i in range(min(6, len(side_levels) - 1)):
                p0 = float(side_levels[i].get("price", 0.0))
                p1 = float(side_levels[i + 1].get("price", 0.0))
                if p0 > 0 and p1 > 0:
                    add_diff(p0, p1)

        if not diffs:
            return None

        tick = min(diffs)
        if tick < 0.0001 or tick > 5:
            return None
        return tick

    def _round_to_tick(self, price: float) -> float:
        t = self.tick_size if self.tick_size > 0 else 0.01
        ticks = round(price / t)
        return round(ticks * t, 2)

    def _update_indicators(self):
        if self.last_mid <= 0:
            return

        # Tick inference
        inferred = self._infer_tick_size()
        if inferred:
            self.tick_history.append(inferred)
            self.tick_size = min(self.tick_history) if self.tick_history else inferred

        # Price / returns
        if self.price_history:
            prev = self.price_history[-1]
            if prev > 0:
                r = (self.last_mid - prev) / prev
                self.return_history.append(r)
                self.volatility += self.vol_smoothing * (abs(r) - self.volatility)
        self.price_history.append(self.last_mid)

        # Best bid/ask "jitter" memory + book depth
        if self.last_bid > 0:
            self.best_bid_history.append(self.last_bid)
        if self.last_ask > 0:
            self.best_ask_history.append(self.last_ask)
        self.book_depth_history.append((len(self.bids) if self.bids else 0, len(self.asks) if self.asks else 0))

        # Spread tracking
        if self.last_spread > 0:
            self.spread_history.append(self.last_spread)
            if self.normal_spread is None:
                self.normal_spread = self.last_spread
            else:
                self.normal_spread += self.spread_smoothing * (self.last_spread - self.normal_spread)

        # Top-of-book imbalance
        total_top = self.bid_size + self.ask_size
        if total_top > 0:
            raw_imb = (self.bid_size - self.ask_size) / total_top
            self.imbalance_history.append(raw_imb)
            self.smoothed_imbalance += self.imbalance_smoothing * (raw_imb - self.smoothed_imbalance)

        # Fair value (EMA)
        if self.fair_value is None:
            self.fair_value = self.last_mid
        else:
            self.fair_value += self.fair_value_smoothing * (self.last_mid - self.fair_value)

        # Trade flow (if trades exist)
        step_buy, step_sell = 0, 0
        for tr in self.trades:
            qty = int(tr.get("qty", 0))
            side = tr.get("side", "")
            if side == "BUY":
                step_buy += qty
            else:
                step_sell += qty
        self.flow_history.append((step_buy, step_sell))

        # Update momentum window based on realized vol stdev of returns
        self._update_momentum_window()

        # Update normal_market-like classifier after indicator refresh
        self._update_normal_market_likeness()

    def _update_normal_market_likeness(self):
        """
        Maintain a rolling "normal_market-like" score based on stable, liquid,
        low-vol conditions (uses memory).
        """
        # Basic prerequisites
        if self.last_bid <= 0 or self.last_ask <= 0:
            return

        spread = self.last_ask - self.last_bid
        # Use a safe tick for feature calculations; book gaps can make inferred tick too large.
        t = self.tick_size if (self.tick_size and self.tick_size > 0) else 0.01
        t = max(0.01, min(t, 0.25))

        # Depth: normal_market tends to show multiple levels on both sides.
        bid_levels = len(self.bids) if self.bids else 0
        ask_levels = len(self.asks) if self.asks else 0
        depth_ok = 1.0 if (bid_levels >= 4 and ask_levels >= 4) else 0.0

        # Tight-ish spread in ticks (not too wide, not zero).
        spread_ticks = spread / max(0.01, t)
        spread_ok = 1.0 if (spread > 0 and 1.0 <= spread_ticks <= 6.0) else 0.0

        # Quote stability: count how often best bid/ask changes over recent window.
        def change_rate(xs: deque) -> float:
            vals = list(xs)
            if len(vals) < 8:
                return 1.0
            changes = 0
            for i in range(1, len(vals)):
                if vals[i] != vals[i - 1]:
                    changes += 1
            return changes / float(max(1, len(vals) - 1))

        bid_cr = change_rate(self.best_bid_history)
        ask_cr = change_rate(self.best_ask_history)
        stability_ok = 1.0 if (bid_cr < 0.55 and ask_cr < 0.55) else 0.0

        # Low-ish volatility (use normalized vol proxy when we have enough data).
        vol01 = self._vol_regime_01() if len(self.price_history) >= 10 else 0.0
        vol_ok = 1.0 if vol01 < 0.55 else 0.0

        # Not "HFT competitive": if fill-rate isn't terrible, we're more likely in normal_market-like.
        fill_ok = 1.0
        if self.current_step > 120:
            window = 80
            cutoff = self.current_step - window
            recent_fills = 0
            for s in self.fill_steps:
                if s >= cutoff:
                    recent_fills += 1
            fill_rate = recent_fills / float(max(1, window))
            fill_ok = 1.0 if fill_rate >= 0.02 else 0.0

        sample = (depth_ok + spread_ok + stability_ok + vol_ok + fill_ok) / 5.0
        a = self._nm_like_alpha
        self.nm_like_score = (1.0 - a) * self.nm_like_score + a * sample

        if not self.nm_like and self.nm_like_score >= self._nm_like_on and self.current_step >= 10:
            self.nm_like = True
        elif self.nm_like and self.nm_like_score <= self._nm_like_off:
            self.nm_like = False

    def _update_momentum_window(self):
        # rolling stdev of returns
        if len(self.price_history) < 3:
            self.momentum_window = self.min_momentum_window
            return

        window = min(len(self.price_history), self.volatility_lookback)
        prices = list(self.price_history)[-window:]
        rets = []
        for i in range(1, len(prices)):
            if prices[i - 1] != 0:
                rets.append((prices[i] - prices[i - 1]) / prices[i - 1])
        if len(rets) < 2:
            self.momentum_window = self.min_momentum_window
            return

        try:
            vol = statistics.stdev(rets)
        except Exception:
            vol = 0.0

        self.momentum_window = self.max_momentum_window if vol > self.volatility_threshold_for_window else self.min_momentum_window

    def _calc_momentum(self) -> float:
        if len(self.price_history) < 2:
            return 0.0
        window = min(len(self.price_history), self.momentum_window)
        recent = list(self.price_history)[-window:]
        if recent[0] == 0:
            return 0.0
        chg = (recent[-1] - recent[0]) / recent[0]
        return max(-1.0, min(1.0, chg / self.momentum_threshold))

    def _vol_regime_01(self) -> float:
        v = max(self.vol_floor, min(self.vol_ceiling, self.volatility))
        return (v - self.vol_floor) / (self.vol_ceiling - self.vol_floor)

    def _price_deviation(self) -> float:
        if not self.fair_value or self.fair_value <= 0:
            return 0.0
        return (self.last_mid - self.fair_value) / self.fair_value

    def _book_depth_imbalance(self, levels: int = 3) -> float:
        bid_depth = sum(int(b.get("qty", 0)) for b in self.bids[:levels]) if self.bids else 0
        ask_depth = sum(int(a.get("qty", 0)) for a in self.asks[:levels]) if self.asks else 0
        tot = bid_depth + ask_depth
        if tot == 0:
            return 0.0
        return (bid_depth - ask_depth) / tot

    def _trade_flow_imbalance(self) -> float:
        buy = sum(x[0] for x in self.flow_history)
        sell = sum(x[1] for x in self.flow_history)
        tot = buy + sell
        if tot == 0:
            return 0.0
        return (buy - sell) / tot

    # =========================================================================
    # REGIME DETECTION
    # =========================================================================

    def _detect_regime(self):
        # Need some data
        if len(self.price_history) < 30:
            self.current_regime = "WARMUP"
            return

        vol01 = self._vol_regime_01()
        dev = self._price_deviation()
        spread = self.last_spread
        normal_sp = self.normal_spread if (self.normal_spread and self.normal_spread > 0) else spread

        # Flash-crash heuristic: large move over last ~5 steps
        recent = list(self.price_history)[-6:]
        if len(recent) >= 6 and recent[0] > 0:
            move = (recent[-1] - recent[0]) / recent[0]
            if abs(move) > 0.0007:  # same scale as your stressed bot heuristic
                self.current_regime = "FLASH_CRASH"
                return

        # Fill-rate heuristic (HFT dominated / low-liquidity): fills per step in recent window
        # Use fill steps in last 80 steps
        window = 80
        recent_fills = 0
        cutoff = self.current_step - window
        for s in self.fill_steps:
            if s >= cutoff:
                recent_fills += 1
        fill_rate = recent_fills / float(max(1, window))  # fills/step

        # If we basically never get filled, we’re in a competitive / adverse selection regime
        if self.current_step > 100 and fill_rate < 0.02:
            self.current_regime = "HFT_COMPETITIVE"
            return

        # Stressed: high vol or very wide spread
        wide_spread = (normal_sp > 0 and spread > 2.0 * normal_sp) or spread > 0.10
        if vol01 > 0.70 or wide_spread or abs(dev) > 2.0 * 0.002:
            self.current_regime = "STRESSED"
            return

        # Normal vs calm
        self.current_regime = "CALM" if vol01 < 0.25 else "NORMAL"

    # =========================================================================
    # ORDER SIZING + INVENTORY CLAMPS (multiples of 100)
    # =========================================================================
    def _clamp_qty_for_inventory(self, qty: int, side: str) -> int:
        effective_limit = self.max_inventory - self.inventory_buffer
        if side == "BUY":
            room = effective_limit - self.inventory
            if room <= 0:
                return 0
            qty = min(qty, room)
        else:
            room = effective_limit + self.inventory
            if room <= 0:
                return 0
            qty = min(qty, room)
        qty = (qty // 100) * 100
        return qty

    def _qty_from_momentum(self, momentum: float, side: str) -> int:
        abs_m = abs(momentum)
        qty_range = self.max_qty - self.base_qty

        if side == "BUY":
            if momentum > 0:
                scale = abs_m
            else:
                scale = max(0.0, 0.5 - abs_m * 0.5)
        else:
            if momentum < 0:
                scale = abs_m
            else:
                scale = max(0.0, 0.5 - abs_m * 0.5)

        raw = self.base_qty + qty_range * scale
        qty = int(round(raw / 100.0) * 100)
        qty = max(self.base_qty, min(self.max_qty, qty))
        return qty

    # =========================================================================
    # OPEN ORDER MANAGEMENT
    # =========================================================================

    def _send_cancel(self, order_id: str):
        try:
            self.order_ws.send(json.dumps({"action": "CANCEL", "order_id": order_id}))
            if order_id in self.open_orders:
                del self.open_orders[order_id]
        except Exception:
            pass

    def _cancel_stale_orders(self):
        if not self.open_orders:
            return

        vol01 = self._vol_regime_01()
        # Leave longer in calm; cancel faster in stress/hft
        ttl = int(30 - 20 * vol01)  # 30 -> 10
        ttl = max(8, min(35, ttl))

        to_cancel = []
        for oid, meta in self.open_orders.items():
            age = self.current_step - int(meta.get("step", self.current_step))
            if age >= ttl:
                to_cancel.append(oid)

        # If too many open orders, cancel oldest
        if len(self.open_orders) > self.max_open_orders_soft:
            oldest = sorted(self.open_orders.items(), key=lambda kv: kv[1].get("step", 0))
            excess = len(self.open_orders) - self.max_open_orders_soft
            for oid, _ in oldest[:excess]:
                to_cancel.append(oid)

        for oid in list(dict.fromkeys(to_cancel)):
            self._send_cancel(oid)

    def _cancel_opposite_side_orders(self, next_side: str):
        opp = "SELL" if next_side == "BUY" else "BUY"
        to_cancel = [oid for oid, meta in self.open_orders.items() if meta.get("side") == opp]
        for oid in to_cancel:
            self._send_cancel(oid)

    # =========================================================================
    # STRATEGY SWITCHBOARD
    # =========================================================================
    
    def decide_orders(self) -> List[Dict]:
        """
        ╔══════════════════════════════════════════════════════════════════╗
        ║                    YOUR STRATEGY GOES HERE!                       ║
        ╠══════════════════════════════════════════════════════════════════╣
        ║  Input:                                                           ║
        ║    - bid: Best bid price                                          ║
        ║    - ask: Best ask price                                          ║
        ║    - mid: Mid price (average of bid and ask)                      ║
        ║                                                                   ║
        ║  Available state:                                                 ║
        ║    - self.inventory: Your current position                         ║
        ║    - self.pnl: Your realized PnL                                  ║
        ║    - self.current_step: Current simulation step                   ║
        ║                                                                   ║
        ║  Return:                                                          ║
        ║    - {"side": "BUY"|"SELL", "price": X, "qty": N}                 ║
        ║    - Or return None to not send an order                          ║
        ╚══════════════════════════════════════════════════════════════════╝
        """
        
        # Basic validity
        if self.last_bid <= 0 or self.last_ask <= 0:
            return []

        # If conditions look like the baseline "normal_market", use the legacy strict
        # strategy (but detected from market data, not scenario name).
        if self.nm_like:
            o = self._nm_decide_order(self.last_bid, self.last_ask, self.last_mid)
            return [o] if o else []

        # WARMUP: don’t trade immediately (for non-legacy mode)
        if self.current_regime == "WARMUP":
            return []

        # Universal safety: if spread is basically zero, skip
        # Clamp tick for safety: inferred tick can be inflated by book gaps.
        safe_tick = self.tick_size if (self.tick_size and self.tick_size > 0) else 0.01
        safe_tick = max(0.01, min(safe_tick, 0.05))
        if (self.last_ask - self.last_bid) < max(0.02, safe_tick):
            return []

        # Strong inventory flattening if we’re carrying risk in ugly regimes
        if self.current_regime in ("STRESSED", "FLASH_CRASH"):
            flatten = self._inventory_panic_flatten(inv_soft=800)
            if flatten:
                return [flatten]

        # Regime routing
        if self.current_regime in ("CALM", "NORMAL"):
            o = self._strategy_normal_inside_spread()
            return [o] if o else []

        if self.current_regime == "HFT_COMPETITIVE":
            o = self._strategy_hft_meanrev_single()
            return [o] if o else []

        # STRESSED / FLASH_CRASH
        o = self._strategy_stressed_adaptive()
        return [o] if o else []

    def _nm_calculate_momentum(self) -> float:
        if len(self._nm_price_history) < 2:
            return 0.0

        window = min(len(self._nm_price_history), self._nm_momentum_window)
        recent_prices = self._nm_price_history[-window:]

        if recent_prices[0] == 0:
            return 0.0

        price_change = (recent_prices[-1] - recent_prices[0]) / recent_prices[0]
        momentum = max(-1.0, min(1.0, price_change / self._nm_momentum_threshold))
        return momentum

    def _nm_calculate_volatility(self) -> float:
        if len(self._nm_price_history) < 3:
            return 0.0

        window = min(len(self._nm_price_history), self._nm_volatility_lookback)
        prices = self._nm_price_history[-window:]

        returns = [(prices[i] - prices[i - 1]) / prices[i - 1] for i in range(1, len(prices)) if prices[i - 1] != 0]

        if len(returns) < 2:
            return 0.0

        return statistics.stdev(returns)

    def _nm_update_momentum_window(self):
        vol = self._nm_calculate_volatility()
        if vol > self._nm_volatility_threshold:
            self._nm_momentum_window = self._nm_max_momentum_window
        else:
            self._nm_momentum_window = self._nm_min_momentum_window

    def _nm_calculate_qty_from_momentum(self, momentum: float, side: str) -> int:
        abs_momentum = abs(momentum)
        qty_range = self._nm_max_qty - self._nm_base_qty

        if side == "BUY":
            if momentum > 0:
                scale = abs_momentum
            else:
                scale = max(0, 0.5 - abs_momentum * 0.5)
        else:  # SELL
            if momentum < 0:
                scale = abs_momentum
            else:
                scale = max(0, 0.5 - abs_momentum * 0.5)

        raw_qty = self._nm_base_qty + qty_range * scale
        qty = int(round(raw_qty / 100) * 100)
        qty = max(self._nm_base_qty, min(self._nm_max_qty, qty))
        return qty

    def _nm_clamp_qty_for_inventory(self, qty: int, side: str) -> int:
        effective_limit = self.max_inventory - self.inventory_buffer

        if side == "BUY":
            room = effective_limit - self.inventory
            if room <= 0:
                return 0
            qty = min(qty, room)
        else:  # SELL
            room = effective_limit + self.inventory
            if room <= 0:
                return 0
            qty = min(qty, room)

        qty = (qty // 100) * 100
        return qty

    def _nm_decide_order(self, bid: float, ask: float, mid: float) -> Optional[Dict]:
        if bid <= 0 or ask <= 0:
            return None

        if mid > 0:
            self._nm_price_history.append(mid)
            if len(self._nm_price_history) > self._nm_momentum_window * 2:
                self._nm_price_history = self._nm_price_history[-self._nm_momentum_window :]

        spread = ask - bid
        if spread < 0.02:
            return None

        if self.current_step % 5 != 0:
            return None

        self._nm_update_momentum_window()
        momentum = self._nm_calculate_momentum()

        if (self.current_step // 5) % 2 == 0:
            price = round(bid + 0.01, 2)
            if price >= ask:
                return None
            qty = self._nm_calculate_qty_from_momentum(momentum, "BUY")
            qty = self._nm_clamp_qty_for_inventory(qty, "BUY")
            if qty < self._nm_base_qty:
                return None
            return {"side": "BUY", "price": price, "qty": qty}
        else:
            price = round(ask - 0.01, 2)
            if price <= bid:
                return None
            qty = self._nm_calculate_qty_from_momentum(momentum, "SELL")
            qty = self._nm_clamp_qty_for_inventory(qty, "SELL")
            if qty < self._nm_base_qty:
                return None
            return {"side": "SELL", "price": price, "qty": qty}

    # -------------------------
    # NORMAL: 1c inside spread, adaptive momentum qty, light throttle
    # -------------------------

    def _strategy_normal_inside_spread(self) -> Optional[Dict]:
        # throttle so we don’t stack open orders
        if self.current_step % 5 != 0:
            return None

        momentum = self._calc_momentum()

        # alternate side deterministically
        if (self.current_step // 5) % 2 == 0:
            side = "BUY"
            price = self.last_bid + max(self.tick_size, 0.01)
            if price >= self.last_ask:
                return None
        else:
            side = "SELL"
            price = self.last_ask - max(self.tick_size, 0.01)
            if price <= self.last_bid:
                return None

        price = self._round_to_tick(price)

        qty = self._qty_from_momentum(momentum, side)
        qty = self._clamp_qty_for_inventory(qty, side)
        if qty < self.base_qty:
            return None

        return {"side": side, "price": price, "qty": qty}

    # -------------------------
    # HFT_COMPETITIVE: imbalance + mean reversion, tick-aware, single-order, adaptive throttle
    # -------------------------

    def _strategy_hft_meanrev_single(self) -> Optional[Dict]:
        # Need some history
        if len(self.price_history) < 60:
            return None

        vol01 = self._vol_regime_01()
        # Trade less in stress even inside HFT regime
        self.current_throttle = int(6 + vol01 * 10)  # 6 -> 16
        if self.current_step - self.last_order_step < self.current_throttle:
            return None

        # Signals
        book_imb = self._book_depth_imbalance(levels=3)
        flow_imb = self._trade_flow_imbalance()
        dev = self._price_deviation()

        combined_imb = 0.6 * book_imb + 0.4 * flow_imb

        # Mean reversion signal
        deviation_threshold = 0.002
        mean_rev = 0.0
        if abs(dev) > deviation_threshold:
            mean_rev = -dev / deviation_threshold
            mean_rev = max(-1.0, min(1.0, mean_rev))

        # Weighting: mean reversion dominates as vol increases
        mean_w = 0.4 + 0.4 * vol01
        imb_w = 1.0 - mean_w
        signal = mean_w * mean_rev + imb_w * combined_imb

        # Inventory steering
        inv_ratio = max(-1.0, min(1.0, self.inventory / float(self.max_inventory)))
        if inv_ratio > 0.25:
            signal = -1.0
        elif inv_ratio < -0.25:
            signal = 1.0

        if signal > 0.2:
            side = "BUY"
            strength = min(1.0, signal)
        elif signal < -0.2:
            side = "SELL"
            strength = min(1.0, abs(signal))
        else:
            return None

        # Qty: smaller when vol high
        max_active = int(round((self.base_qty + (1.0 - vol01) * (self.max_qty - self.base_qty)) / 100) * 100)
        max_active = max(self.base_qty, min(self.max_qty, max_active))
        qty = int(round((self.base_qty + (max_active - self.base_qty) * strength) / 100) * 100)
        qty = max(self.base_qty, min(self.max_qty, qty))
        qty = self._clamp_qty_for_inventory(qty, side)
        if qty < self.base_qty:
            return None

        # Price: join when tight, step inside when wide
        t = self.tick_size if self.tick_size > 0 else 0.01
        spread = self.last_ask - self.last_bid
        inside_ticks = 1 if spread >= 4 * t else 0

        if side == "BUY":
            price = self.last_bid + inside_ticks * t
            price = min(price, self.last_ask - t)
        else:
            price = self.last_ask - inside_ticks * t
            price = max(price, self.last_bid + t)

        price = self._round_to_tick(price)

        self.last_order_step = self.current_step
        return {"side": side, "price": price, "qty": qty}
    
    # =========================================================================
    # ORDER HANDLING
    # =========================================================================

    # -------------------------
    # STRESSED/FLASH: adaptive contrarian + momentum, plus stronger throttling & inventory bias
    # -------------------------

    def _strategy_stressed_adaptive(self) -> Optional[Dict]:
        vol01 = self._vol_regime_01()
        momentum = self._calc_momentum()
        dev = self._price_deviation()

        # throttling: in stress/flash, trade less (avoid adverse selection)
        # (Lower aggressiveness => slower order frequency.)
        throttle = int(8 + vol01 * 22)  # 8 -> 30
        if self.current_regime == "FLASH_CRASH":
            throttle = int(10 + vol01 * 26)  # 10 -> 36 (even more conservative in flash)
        if self.current_step - self.last_order_step < throttle:
            return None

        # Decide preferred direction
        preferred_side = None

        if self.current_regime == "FLASH_CRASH":
            # contrarian on sharp move: buy big dips / sell big spikes
            if momentum < -0.10 or dev < -0.003:
                preferred_side = "BUY"
            elif momentum > 0.10 or dev > 0.003:
                preferred_side = "SELL"
        else:
            # STRESSED: mean-revert if far from fair, otherwise be selective with momentum
            if dev < -0.003:
                preferred_side = "BUY"
            elif dev > 0.003:
                preferred_side = "SELL"
            else:
                if momentum > 0.15:
                    preferred_side = "BUY"
                elif momentum < -0.15:
                    preferred_side = "SELL"
                else:
                    return None

        side = preferred_side
        t = max(self.tick_size, 0.01)

        # Price aggressiveness: be MORE passive in stress/flash, but never cross.
        # Quote deeper (further from touch) as volatility rises.
        extra_ticks = 1 + int(round(vol01 * 2))  # 1..3
        if self.current_regime == "FLASH_CRASH":
            extra_ticks += 1  # 2..4 (less aggressive in flash)
        if side == "BUY":
            price = self.last_bid + (extra_ticks * t)
            price = min(price, self.last_ask - t)
        else:
            price = self.last_ask - (extra_ticks * t)
            price = max(price, self.last_bid + t)

        price = self._round_to_tick(price)

        # Qty: scale, but keep conservative in stress/flash (lower aggressiveness => smaller sizes).
        base = self.base_qty
        cap = int(round((base + (1.0 - vol01) * (self.max_qty - base)) / 100) * 100)
        cap = max(base, min(self.max_qty, cap))
        # Hard shrink the cap in ugly regimes
        cap = int(round((cap * (0.70 if self.current_regime == "STRESSED" else 0.55)) / 100) * 100)
        cap = max(base, min(self.max_qty, cap))

        # Also soften the "strength" mapping so we don't jump to big sizes quickly.
        strength = min(1.0, max(abs(momentum) * 0.6, min(1.0, abs(dev) / 0.006)))
        qty = int(round((base + (cap - base) * strength) / 100) * 100)
        qty = max(base, min(self.max_qty, qty))

        # No flash "boost" anymore (explicitly less aggressive in crashes).

        qty = self._clamp_qty_for_inventory(qty, side)
        if qty < self.base_qty:
            return None

        self.last_order_step = self.current_step
        return {"side": side, "price": price, "qty": qty}

    # -------------------------
    # Inventory panic flattening (used in stress/flash, and can also be used elsewhere)
    # -------------------------

    def _inventory_panic_flatten(self, inv_soft: int = 1000) -> Optional[Dict]:
        if abs(self.inventory) < inv_soft:
            return None

        side = "BUY" if self.inventory < 0 else "SELL"
        qty = int(round((min(self.max_qty, max(self.base_qty, abs(self.inventory) // 2)) / 100) * 100))
        qty = max(self.base_qty, min(self.max_qty, qty))
        qty = self._clamp_qty_for_inventory(qty, side)
        if qty < self.base_qty:
            return None

        # Use best price to get out (more likely fill)
        price = self.last_ask if side == "BUY" else self.last_bid
        price = self._round_to_tick(price)
        self.last_order_step = self.current_step
        return {"side": side, "price": price, "qty": qty}
    
    def _send_order(self, order: Dict):
        """Send an order to the exchange."""
        order_id = f"ORD_{self.student_id}_{self.current_step}_{self.orders_sent}"
        
        msg = {
            "order_id": order_id,
            "side": order["side"],
            "price": order["price"],
            "qty": order["qty"]
        }
        
        try:
            self.order_send_times[order_id] = time.time()  # Track send time
            self.order_ws.send(json.dumps(msg))
            self.open_orders[order_id] = {
                "side": msg["side"],
                "price": msg["price"],
                "qty": msg["qty"],
                "step": self.current_step,
            }
            self.orders_sent += 1
        except Exception as e:
            print(f"[{self.student_id}] Send order error: {e}")
    
    def _send_done(self):
        """Signal DONE to advance to the next simulation step."""
        try:
            self.order_ws.send(json.dumps({"action": "DONE"}))
            self.last_done_time = time.time()  # Track when we sent DONE
        except:
            pass
    
    def _on_order_response(self, ws, message: str):
        """Handle order responses and fills."""
        try:
            recv_time = time.time()
            data = json.loads(message)
            msg_type = data.get("type")
            
            if msg_type == "AUTHENTICATED":
                print(f"[{self.student_id}] Authenticated - ready to trade!")
                self.authenticated = True
            
            elif msg_type == "FILL":
                qty = int(data.get("qty", 0))
                price = float(data.get("price", 0.0))
                side = data.get("side", "")
                order_id = data.get("order_id", "")
                remaining = int(data.get("remaining", 0)) if "remaining" in data else 0
                
                # Measure fill latency
                if order_id in self.order_send_times:
                    fill_latency = (recv_time - self.order_send_times[order_id]) * 1000  # ms
                    self.fill_latencies.append(fill_latency)
                    del self.order_send_times[order_id]
                
                # Track open orders
                if remaining == 0 and order_id in self.open_orders:
                    del self.open_orders[order_id]

                # Update inventory and cash flow
                if side == "BUY":
                    self.inventory += qty
                    self.cash_flow -= qty * price  # Spent cash to buy
                else:
                    self.inventory -= qty
                    self.cash_flow += qty * price  # Received cash from selling
                
                # Calculate mark-to-market PnL using mid price
                self.pnl = self.cash_flow + self.inventory * self.last_mid

                # Track fills for regime detection
                self.fill_count += 1
                self.last_fill_step = self.current_step
                self.fill_steps.append(self.current_step)

                if self.current_step % 200 == 0:
                    avg_lat = statistics.mean(self.step_latencies[-100:]) if self.step_latencies else 0.0
                    print(f"[{self.student_id}] Step {self.current_step} | Regime: {self.current_regime} | Orders: {self.orders_sent} | Inv: {self.inventory} | PnL: {self.pnl:.2f} | AvgStepLat: {avg_lat:.1f}ms")
                
                print(f"[{self.student_id}] FILL: {side} {qty} @ {price:.2f} | Inventory: {self.inventory} | PnL: {self.pnl:.2f}")
            
            elif msg_type == "ERROR":
                print(f"[{self.student_id}] ERROR: {data.get('message')}")
                
        except Exception as e:
            print(f"[{self.student_id}] Order response error: {e}")
    
    # =========================================================================
    # ERROR HANDLING
    # =========================================================================
    
    def _on_error(self, ws, error):
        if self.running:
            print(f"[{self.student_id}] WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        self.running = False
        print(f"[{self.student_id}] Connection closed (status: {close_status_code})")
    
    # =========================================================================
    # MAIN RUN LOOP
    # =========================================================================
    
    def run(self):
        """Main entry point - register, connect, and run."""
        # Step 1: Register
        if not self.register():
            return
        
        # Step 2: Connect
        if not self.connect():
            return
        
        # Step 3: Run until complete
        print(f"[{self.student_id}] Running... Press Ctrl+C to stop")
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"\n[{self.student_id}] Stopped by user")
        finally:
            self.running = False
            if self.market_ws:
                self.market_ws.close()
            if self.order_ws:
                self.order_ws.close()
            
            print(f"\n[{self.student_id}] Final Results:")
            print(f"  Orders Sent: {self.orders_sent}")
            print(f"  Inventory: {self.inventory}")
            print(f"  PnL: {self.pnl:.2f}")
            if self.fill_latencies:
                print(f"  Avg Fill Latency: {statistics.mean(self.fill_latencies):.1f}ms")
            
            # Print latency statistics
            if self.step_latencies:
                print(f"\n  Step Latency (ms):")
                print(f"    Min: {min(self.step_latencies):.1f}")
                print(f"    Max: {max(self.step_latencies):.1f}")
                print(f"    Avg: {sum(self.step_latencies)/len(self.step_latencies):.1f}")
            
            if self.fill_latencies:
                print(f"\n  Fill Latency (ms):")
                print(f"    Min: {min(self.fill_latencies):.1f}")
                print(f"    Max: {max(self.fill_latencies):.1f}")
                print(f"    Avg: {sum(self.fill_latencies)/len(self.fill_latencies):.1f}")


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Student Trading Algorithm",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  Local server:
    python student_algorithm.py --name team_alpha --password secret123 --scenario normal_market
    
  Deployed server (HTTPS):
    python student_algorithm.py --name team_alpha --password secret123 --scenario normal_market --host 3.98.52.120:8433 --secure
        """
    )
    
    parser.add_argument("--name", required=True, help="Your team name")
    parser.add_argument("--password", required=True, help="Your team password")
    parser.add_argument("--scenario", default="normal_market", help="Scenario to run")
    parser.add_argument("--host", default="localhost:8080", help="Server host:port")
    parser.add_argument("--secure", action="store_true", help="Use HTTPS/WSS (for deployed servers)")
    args = parser.parse_args()
    
    bot = TradingBot(
        student_id=args.name,
        host=args.host,
        scenario=args.scenario,
        password=args.password,
        secure=args.secure
    )
    
    bot.run()