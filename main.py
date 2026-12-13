"""Momentum-flow scalp bot for pump.fun paper replay (protocol v2).

Idea: in a 6-hour window most new coins die; the ones that pay show
early, broad buy flow (several distinct buyers, net SOL inflow) with
price rising but not yet parabolic. Buy small (0.12 SOL), take profit
in two steps, cut losers fast, trail winners, and keep cycling so at
least 20 coins get a round trip. Deterministic: no randomness, no
clock, decisions only from the event stream.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000
BUY_SOL = 0.12  # small enough for 20+ round trips, big enough vs fees
MAX_POSITIONS = 8
TAKE_PROFIT_1 = 1.35   # sell half
TAKE_PROFIT_2 = 1.90   # sell rest
STOP_LOSS = 0.72
TRAIL = 0.78           # exit if price falls to 78% of peak after +20%
MAX_HOLD_SLOTS = 900   # ~6 minutes at 0.4s slots
COOLDOWN_SLOTS = 600


class Coin:
    __slots__ = ("mint", "born", "price", "first_price", "buys", "sells",
                 "buyers", "net_sol", "real_sol", "last_slot", "trades")

    def __init__(self, mint, slot):
        self.mint = mint
        self.born = slot
        self.price = 0.0
        self.first_price = 0.0
        self.buys = 0
        self.sells = 0
        self.buyers = set()
        self.net_sol = 0.0
        self.real_sol = 0.0
        self.last_slot = slot
        self.trades = deque(maxlen=40)


class Bot:
    def __init__(self):
        self.coins = {}
        self.positions = {}   # mint -> dict(entry_price, peak, slot, sold_half)
        self.cooldown = {}
        self.cash = 10.0
        self.seq_orders = 0
        self.round_trips = 0

    def order_id(self, tag):
        self.seq_orders += 1
        return f"{tag}-{self.seq_orders}"

    def on_event(self, ev, slot):
        mint = ev.get("mint")
        if not mint:
            return
        coin = self.coins.get(mint)
        if coin is None:
            coin = self.coins[mint] = Coin(mint, slot)
        coin.last_slot = slot
        kind = ev.get("event")
        if kind == "CreateEvent":
            vs = int(ev.get("virtual_sol_reserves") or 0)
            vt = int(ev.get("virtual_token_reserves") or 0)
            if vt > 0:
                coin.price = vs / vt
                coin.first_price = coin.price
            return
        if kind != "TradeEvent":
            return
        vs = int(ev.get("virtual_sol_reserves") or 0)
        vt = int(ev.get("virtual_token_reserves") or 0)
        if vt > 0 and vs > 0:
            coin.price = vs / vt
            if not coin.first_price:
                coin.first_price = coin.price
        coin.real_sol = int(ev.get("real_sol_reserves") or 0) / LAMPORTS
        sol = int(ev.get("sol_amount") or 0) / LAMPORTS
        if ev.get("is_buy"):
            coin.buys += 1
            coin.net_sol += sol
            if ev.get("user"):
                coin.buyers.add(ev["user"])
            coin.trades.append((slot, sol))
        else:
            coin.sells += 1
            coin.net_sol -= sol
            coin.trades.append((slot, -sol))

    def signal(self, coin, slot):
        """Early broad inflow, price up but not vertical, some real SOL."""
        age = slot - coin.born
        if age < 5 or age > 4500:
            return False
        if coin.buys < 6 or len(coin.buyers) < 4:
            return False
        if coin.net_sol < 1.2 or coin.real_sol < 0.8:
            return False
        if coin.sells > coin.buys * 0.7:
            return False
        if not coin.first_price or not coin.price:
            return False
        move = coin.price / coin.first_price
        if move < 1.15 or move > 3.2:
            return False
        recent = sum(s for sl, s in coin.trades if slot - sl <= 300)
        return recent > 0.35

    def decide(self, slot, account):
        orders = []
        held = {p["mint"]: p for p in account.get("positions", [])}
        self.cash = int(account.get("cash_lamports") or 0) / LAMPORTS
        # Exits first.
        for mint, pos in list(self.positions.items()):
            coin = self.coins.get(mint)
            account_pos = held.get(mint)
            if coin is None or not coin.price or account_pos is None:
                continue
            tokens = int(account_pos["token_amount"])
            if tokens <= 0:
                continue
            ratio = coin.price / pos["entry_price"] if pos["entry_price"] else 1.0
            pos["peak"] = max(pos["peak"], ratio)
            sell_frac = 0.0
            if ratio <= STOP_LOSS:
                sell_frac = 1.0
            elif ratio >= TAKE_PROFIT_2:
                sell_frac = 1.0
            elif ratio >= TAKE_PROFIT_1 and not pos["sold_half"]:
                sell_frac = 0.5
                pos["sold_half"] = True
            elif pos["peak"] >= 1.20 and ratio <= pos["peak"] * TRAIL:
                sell_frac = 1.0
            elif slot - pos["slot"] > MAX_HOLD_SLOTS and ratio < 1.10:
                sell_frac = 1.0
            if sell_frac:
                amount = int(tokens * sell_frac)
                if amount > 0:
                    orders.append({
                        "side": "sell",
                        "client_id": self.order_id("sell"),
                        "mint": mint,
                        "token_amount": str(amount),
                        "max_slippage_bps": 2500,
                    })
                    if sell_frac >= 1.0:
                        self.round_trips += 1
                        self.cooldown[mint] = slot + COOLDOWN_SLOTS
                        del self.positions[mint]
        # Entries: strongest net inflow first, deterministic tie-break.
        if len(self.positions) < MAX_POSITIONS and self.cash > BUY_SOL * 1.5:
            cands = [
                c for c in self.coins.values()
                if c.mint not in self.positions
                and slot >= self.cooldown.get(c.mint, 0)
                and self.signal(c, slot)
            ]
            cands.sort(key=lambda c: (-c.net_sol, c.mint))
            for coin in cands[: MAX_POSITIONS - len(self.positions)]:
                orders.append({
                    "side": "buy",
                    "client_id": self.order_id("buy"),
                    "mint": coin.mint,
                    "quote_lamports": str(int(BUY_SOL * LAMPORTS)),
                    "max_slippage_bps": 2500,
                })
                self.positions[coin.mint] = {
                    "entry_price": coin.price,
                    "peak": 1.0,
                    "slot": slot,
                    "sold_half": False,
                }
                if len(orders) >= 10:
                    break
        return orders[:10]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            capital = int((msg.get("capital") or {}).get("lamports") or 0)
            if capital:
                bot.cash = capital / LAMPORTS
        elif kind == "batch":
            slot = int(msg.get("slot") or 0)
            for ev in msg.get("events") or []:
                bot.on_event(ev, slot)
            for mark in msg.get("marks") or []:
                coin = bot.coins.get(mark.get("mint"))
                if coin is not None:
                    vq = int(mark.get("virtual_quote_reserves") or 0)
                    vt = int(mark.get("virtual_token_reserves") or 0)
                    if vt > 0 and vq > 0:
                        coin.price = vq / vt
            orders = bot.decide(slot, msg.get("account") or {})
            out.write(json.dumps(
                {"type": "reply", "seq": msg.get("seq", 0), "orders": orders}
            ) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
