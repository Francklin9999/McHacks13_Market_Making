# Trading Algorithm Template

A Python trading bot that connects to the exchange simulator and runs a **regime-switching strategy** (see `student_algorithm.py`).

## Quick Start
Available scenarios:
- normal_market
- stressed_market
- flash_crash
- hft_dominated
- mini_flash_crash
- full_day_mixed

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Get Your Team Credentials

Ask the organizers to register your team.
- **Team Name:** `team_alpha`
- **Password:** `secret123`

### 3. Run Your Algorithm

**Deployed server (HTTPS):**
```bash
python student_algorithm.py --name team_alpha --password secret123 --scenario normal_market --host ip:host --secure
```

### 4. Manual Trading (Optional)

Use `manual_trader.py` to manually submit orders and explore the market:

```bash
python manual_trader.py --name team_alpha --password secret123 --scenario normal_market
```

Commands: `buy <qty> <price>` | `sell <qty> <price>` | `step` | `quit`

---

## Current Strategy (in `student_algorithm.py`)

The bot updates indicators each market-data step, detects a market regime, then routes to a regime-specific execution strategy.

### High-level flow

- **Market data ingest**: `_on_market_data()` updates top-of-book (`bid/ask`, sizes), full book (`bids/asks` levels), and recent trades.
- **Indicators** (`_update_indicators()`):
  - **Tick size inference** from book level gaps (stored in `tick_history`, uses min observed)
  - **Fair value** as an EMA of mid (`fair_value`)
  - **Volatility proxy** as an EMA of absolute returns (`volatility`)
  - **Momentum** over an adaptive window (`momentum_window`) based on rolling return stdev
  - **Imbalance features**: top-of-book imbalance + multi-level depth imbalance + trade-flow imbalance
- **Normal-market-like classifier** (`_update_normal_market_likeness()`):
  - Uses book depth, spread-in-ticks, quote stability, volatility, and fill-rate to maintain a smoothed `nm_like_score`
  - If `nm_like` is true, the bot uses a legacy “normal_market” behavior (alternating buy/sell 1¢ inside the spread every 5 steps).
- **Regime detection** (`_detect_regime()`):
  - `WARMUP` until enough history
  - `FLASH_CRASH` on sharp recent moves
  - `HFT_COMPETITIVE` when recent fill-rate is very low
  - `STRESSED` on high vol / wide spread / large deviation from fair value
  - else `CALM` vs `NORMAL`
- **Order decision**: `decide_orders()` returns **0 or 1 orders** per step in the current implementation.

### Execution per regime

- **CALM/NORMAL** (`_strategy_normal_inside_spread()`):
  - Places **one order 1 tick inside the spread**, alternating side every 5 steps
  - **Quantity scales with momentum**, then is clamped to inventory limits (multiples of 100)
- **HFT_COMPETITIVE** (`_strategy_hft_meanrev_single()`):
  - Uses a combined signal from **mean reversion vs fair value deviation** and **book/trade-flow imbalance**
  - Adaptive throttling (slower when volatility is higher)
  - Joins/steps inside depending on spread width (tick-aware), **single order at a time**
- **STRESSED/FLASH_CRASH** (`_strategy_stressed_adaptive()`):
  - More conservative throttling
  - In `FLASH_CRASH`, behaves **contrarian** (buy sharp dips / sell spikes) using momentum + deviation
  - Quotes are more passive (deeper inside the book without crossing)
  - **Inventory “panic flatten”** can trigger to reduce large positions (`_inventory_panic_flatten()`)

### Risk & hygiene

- **Inventory limits**: `max_inventory` with an `inventory_buffer` (strategy clamps orders to stay away from the hard cap)
- **Order sizing**: 100–500, always rounded to **multiples of 100**
- **Open orders**: tracks `open_orders` and cancels stale orders (shorter TTL in more volatile regimes)
- **Self-match avoidance**: before placing a new order, cancels resting orders on the opposite side

---

## Command Line Arguments

| Argument | Required | Description |
|----------|----------|-------------|
| `--name` | Yes | Your team name |
| `--password` | Yes | Your team password |
| `--scenario` | No | Scenario to run (default: `normal_market`) |
| `--host` | No | Server host:port (default: `localhost:8080`) |
| `--secure` | No | Use HTTPS/WSS for deployed servers |

---

## Important Rules

| Rule | Limit |
|------|-------|
| Max open orders | 50 |
| Order quantity | 100-500 per order |
| Rate limit | 1000 runs per hour |

---

## Files

| File | Description |
|------|-------------|
| `student_algorithm.py` | Main algorithm template - **edit this!** |
| `manual_trader.py` | Interactive manual trading tool |
| `requirements.txt` | Python dependencies |

