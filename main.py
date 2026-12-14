#!/usr/bin/env python3
"""Selective momentum paper-trading bot for a 6-hour pump.fun replay.

Protocol: agent-fun/replay/v2.  The harness sends one hello line, then a
batch line per slot (events, marks, fills, account), and this bot answers
each batch with exactly one reply line echoing the batch seq and carrying
its orders.  stdout is reserved for replies; nothing else is printed.

Design, in short:
  * Enter only coins that already show broad, accelerating buy flow well
    after launch, with enough real SOL reserve that an order is not all
    self-impact.  Never chase a coin that has already run too far.
  * Start small and pyramid into strength while flow continues, so the
    size is in the coins that keep going (the right tail pays for the
    many small stopped-out entries).
  * Leave on a cost stop, a trailing stop once a gain is armed, a flow
    reversal, a holding-time cap, or the end of the 6-hour window.
  * Keep a schedule of tiny round-trip probes on liquid coins so the
    distinct-coin guardrail is met early, not in a rush at the end.
  * Stop opening new risk if equity falls far from its peak, well before
    the 50% drawdown guardrail could be touched.

Everything is deterministic: no clock, no environment, no randomness.
Time comes only from event timestamps and slot numbers in the batches.
"""

import json
import math
import sys
from collections import deque

LAMPORTS = 1_000_000_000.0

# --- strategy constants (SOL units unless noted) ---------------------------
WINDOW_SEC = 6 * 3600          # the final window is six hours
NO_NEW_MAIN_AFTER = 5.45 * 3600
FLATTEN_AFTER = 5.72 * 3600
PROBE_TARGET = 28              # round trips wanted (guardrail needs 20)
PROBE_SOL = 0.018              # comfortably above the 0.01 SOL minimum
MAX_MAIN_COST = 4.5            # per-position cost cap
MAX_TOTAL_COST = 9.0           # summed cost cap across main positions
MAX_ADDS = 18
ADD_INTERVAL = 3.0             # seconds between pyramid adds
ENTRY_COOLDOWN = 20 * 60.0
MAX_ENTRIES_PER_MINT = 3
HOLD_SOFT = 35 * 60.0          # leave a flat position after this long
HOLD_HARD = 60 * 60.0          # leave almost anything after this long
STOP_RATIO = 0.87              # realizable value / cost stop
DD_NO_NEW = 0.70               # equity/peak below this: no new risk
DD_SHED = 0.62                 # below this: shed losing positions


class Coin:
    __slots__ = (
        "mint", "created", "first_seen", "last_seen", "price", "real_sol",
        "virt_sol", "virt_tok", "complete", "trades", "prices",
        "last_eval", "cooldown_until", "entries", "net_by_user", "top_net",
        "top_user",
    )

    def __init__(self, mint, now):
        self.mint = mint
        self.created = None
        self.first_seen = now
        self.last_seen = now
        self.price = 0.0
        self.real_sol = 0.0
        self.virt_sol = 0.0
        self.virt_tok = 0.0
        self.complete = False
        self.trades = deque()   # (ts, signed_sol, is_buy, user)
        self.prices = deque()   # (ts, price)
        self.last_eval = -1e18
        self.cooldown_until = 0.0
        self.entries = 0
        self.net_by_user = {}   # wallet -> net SOL bought (dump risk)
        self.top_net = 0.0      # cached largest net bought by one wallet
        self.top_user = ""


class Position:
    __slots__ = (
        "mint", "kind", "opened", "peak_ratio", "adds", "last_add",
        "exit_wanted", "buy_filled_sol",
    )

    def __init__(self, mint, kind, now):
        self.mint = mint
        self.kind = kind            # "main" or "probe"
        self.opened = now
        self.peak_ratio = 1.0
        self.adds = 0
        self.last_add = now
        self.exit_wanted = False
        self.buy_filled_sol = 0.0


class Bot:
    def __init__(self):
        self.capital = 10.0
        self.max_positions = 5
        self.max_order_bps = 100
        self.max_orders = 16
        self.coins = {}
        self.positions = {}         # mint -> Position (intended/held)
        self.pending = {}           # client_id -> dict
        self.pending_mints = {}     # mint -> count of pending orders
        self.round_trips = set()    # mints with a completed round trip
        self.buy_filled = {}        # mint -> cumulative filled buy SOL
        self.sold_filled = set()    # mints with any filled sell
        self.counter = 0
        self.start_ts = None
        self.anchor_slot = None
        self.anchor_ts = None
        self.first_slot = None
        self.sec_per_slot = 0.25
        self.now = 0.0
        self.cash = 10.0
        self.account_pos = {}       # mint -> (token_amount, cost_sol)
        self.peak_equity = None
        self.last_probe_buy = -1e18
        self.last_probe_scan = -1e18
        self.probe_failures = 0

    # -- protocol helpers ---------------------------------------------------
    def on_hello(self, msg):
        cap = msg.get("capital") or {}
        if cap.get("lamports"):
            self.capital = int(cap["lamports"]) / LAMPORTS
            self.cash = self.capital
        caps = msg.get("caps") or {}
        self.max_positions = int(caps.get("max_open_positions", 5))
        self.max_order_bps = int(caps.get("max_order_bps_of_real_reserve", 100))
        self.max_orders = int(caps.get("max_orders_per_batch", 16))

    def next_id(self, tag):
        self.counter += 1
        return "%s-%d" % (tag, self.counter)

    def coin(self, mint):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, self.now)
            self.coins[mint] = c
        return c

    # -- market state -------------------------------------------------------
    def note_time(self, slot, ts):
        # Event timestamps are the clock.  Slot numbers only interpolate
        # across quiet batches, at a seconds-per-slot rate measured from
        # the stream itself (it is not the nominal slot time: skipped
        # slots make the observed rate much smaller), and the estimate
        # never runs more than a minute past the last real timestamp.
        if ts:
            if self.start_ts is None:
                self.start_ts = ts
                self.first_slot = slot
                self.anchor_slot = slot
                self.anchor_ts = ts
            if ts > self.now:
                self.now = ts
            if slot is not None and self.first_slot is not None and \
                    slot > self.first_slot + 200:
                rate = (ts - self.start_ts) / (slot - self.first_slot)
                if 0.05 < rate < 0.8:
                    self.sec_per_slot = rate
            if slot is not None and ts >= (self.anchor_ts or 0):
                self.anchor_slot = slot
                self.anchor_ts = ts
        elif slot is not None and self.anchor_slot is not None:
            est = self.anchor_ts + (slot - self.anchor_slot) * self.sec_per_slot
            est = min(est, self.anchor_ts + 60.0)
            if est > self.now:
                self.now = est

    def elapsed(self):
        if self.start_ts is None:
            return 0.0
        return max(0.0, self.now - self.start_ts)

    def on_event(self, ev):
        kind = ev.get("event")
        mint = ev.get("mint")
        if not mint:
            return
        ts = float(ev.get("timestamp") or 0)
        if ts:
            self.note_time(ev.get("slot"), ts)
        c = self.coin(mint)
        c.last_seen = self.now
        if kind == "CreateEvent":
            c.created = ts or self.now
            vs = int(ev.get("virtual_sol_reserves") or 0) / LAMPORTS
            vt = float(ev.get("virtual_token_reserves") or 0)
            if vs > 0 and vt > 0:
                c.virt_sol, c.virt_tok = vs, vt
                c.price = vs / vt
            return
        if kind == "CompleteEvent":
            c.complete = True
            return
        if kind != "TradeEvent":
            return
        vs = int(ev.get("virtual_sol_reserves") or 0) / LAMPORTS
        vt = float(ev.get("virtual_token_reserves") or 0)
        real = int(ev.get("real_sol_reserves") or 0) / LAMPORTS
        if vs > 0 and vt > 0:
            c.virt_sol, c.virt_tok = vs, vt
            c.price = vs / vt
        c.real_sol = real
        sol = int(ev.get("sol_amount") or 0) / LAMPORTS
        is_buy = bool(ev.get("is_buy"))
        if self.elapsed() > FLATTEN_AFTER:
            return  # window over: reserves above are all exits still need
        user = ev.get("user") or ""
        if user:
            net = c.net_by_user.get(user, 0.0) + (sol if is_buy else -sol)
            c.net_by_user[user] = net
            if net > c.top_net:
                c.top_net = net
                c.top_user = user
            elif user == c.top_user and net < c.top_net:
                # The largest holder sold: recompute the cache exactly.
                c.top_user, c.top_net = max(
                    c.net_by_user.items(), key=lambda kv: kv[1],
                    default=("", 0.0))
        when = ts or self.now
        c.trades.append((when, sol if is_buy else -sol, is_buy,
                         ev.get("user") or ""))
        if c.price > 0:
            c.prices.append((when, c.price))
        cutoff = self.now - 900.0
        while c.trades and c.trades[0][0] < cutoff:
            c.trades.popleft()
        while c.prices and c.prices[0][0] < cutoff:
            c.prices.popleft()

    def on_mark(self, mark):
        mint = mark.get("mint")
        if not mint:
            return
        c = self.coin(mint)
        vs = int(mark.get("virtual_quote_reserves") or 0) / LAMPORTS
        vt = float(mark.get("virtual_token_reserves") or 0)
        real = int(mark.get("real_quote_reserves") or 0) / LAMPORTS
        if vs > 0 and vt > 0:
            c.virt_sol, c.virt_tok = vs, vt
            c.price = vs / vt
        if real > 0:
            c.real_sol = real
        c.last_seen = self.now

    def on_fill(self, fill):
        cid = fill.get("client_id") or ""
        mint = fill.get("mint") or ""
        side = fill.get("side")
        status = fill.get("status")
        pend = self.pending.pop(cid, None)
        if pend is not None:
            n = self.pending_mints.get(pend["mint"], 0) - 1
            if n > 0:
                self.pending_mints[pend["mint"]] = n
            else:
                self.pending_mints.pop(pend["mint"], None)
        if status != "filled":
            if pend is not None and pend["kind"] == "probe" and side == "buy":
                self.probe_failures += 1
                pos = self.positions.get(mint)
                if pos is not None and pos.kind == "probe" and \
                        mint not in self.account_pos:
                    del self.positions[mint]
            if pend is not None and side == "buy" and mint not in self.account_pos:
                pos = self.positions.get(mint)
                if pos is not None and pos.buy_filled_sol <= 0:
                    # A rejected first buy leaves no position behind; let
                    # the coin be reconsidered after a short pause.
                    c = self.coins.get(mint)
                    if c is not None:
                        c.cooldown_until = max(c.cooldown_until, self.now + 120.0)
                    del self.positions[mint]
            return
        quote = int(fill.get("quote_lamports") or 0) / LAMPORTS
        if side == "buy":
            self.buy_filled[mint] = self.buy_filled.get(mint, 0.0) + quote
            pos = self.positions.get(mint)
            if pos is not None:
                pos.buy_filled_sol += quote
        elif side == "sell":
            self.sold_filled.add(mint)
        if self.buy_filled.get(mint, 0.0) >= 0.01 and mint in self.sold_filled:
            self.round_trips.add(mint)

    # -- valuation ----------------------------------------------------------
    def realizable(self, c, token_amount):
        """SOL a full sell would roughly return, curve impact and fee in."""
        if c is None or token_amount <= 0:
            return 0.0
        if c.virt_sol > 0 and c.virt_tok > 0:
            gross = c.virt_sol * token_amount / (c.virt_tok + token_amount)
            return gross * 0.9875
        return 0.0

    def equity(self):
        total = self.cash
        for mint, (tok, cost) in self.account_pos.items():
            val = self.realizable(self.coins.get(mint), tok)
            total += val if val > 0 else cost
        return total

    def window_stats(self, c, span):
        """Flow statistics over the last `span` seconds of trades."""
        since = self.now - span
        buy_sol = sell_sol = 0.0
        buys = sells = 0
        buyers = {}
        biggest_sell = 0.0
        for ts, signed, is_buy, user in reversed(c.trades):
            if ts < since:
                break
            if is_buy:
                buy_sol += signed
                buys += 1
                buyers[user] = buyers.get(user, 0.0) + signed
            else:
                sell_sol -= signed
                sells += 1
                if -signed > biggest_sell:
                    biggest_sell = -signed
        top_buyer = max(buyers.values()) if buyers else 0.0
        return {
            "buy_sol": buy_sol, "sell_sol": sell_sol,
            "net": buy_sol - sell_sol, "buys": buys, "sells": sells,
            "buyers": len(buyers),
            "top_share": (top_buyer / buy_sol) if buy_sol > 0 else 1.0,
            "biggest_sell": biggest_sell,
        }

    def top_holder_share(self, c):
        """Largest wallet's net bought SOL as a share of the real reserve.

        A bundled launch leaves one wallet holding a large slice of the
        curve; when it exits, the price gaps through any stop.  Coins
        like that are not momentum entries, however strong the flow.
        """
        if c.real_sol <= 0:
            return 0.0
        return c.top_net / c.real_sol

    def price_change(self, c, span):
        if not c.prices or c.price <= 0:
            return 0.0, 0.0
        since = self.now - span
        base = None
        peak = 0.0
        for ts, price in c.prices:
            if ts >= since:
                if base is None:
                    base = price
                if price > peak:
                    peak = price
        if base is None or base <= 0:
            return 0.0, 0.0
        return c.price / base - 1.0, (c.price / peak if peak > 0 else 1.0)

    # -- order construction -------------------------------------------------
    def order_cap_sol(self, c):
        return c.real_sol * self.max_order_bps / 10000.0 * 0.92

    def make_buy(self, orders, c, sol, kind):
        cap = self.order_cap_sol(c)
        sol = min(sol, cap, max(0.0, self.cash - 0.05))
        if sol < 0.012:
            return False
        cid = self.next_id("b" if kind == "main" else "p")
        orders.append({
            "side": "buy", "client_id": cid, "mint": c.mint,
            "quote_lamports": str(int(sol * LAMPORTS)),
            "max_slippage_bps": 600 if kind == "main" else 900,
        })
        self.pending[cid] = {"mint": c.mint, "side": "buy", "kind": kind}
        self.pending_mints[c.mint] = self.pending_mints.get(c.mint, 0) + 1
        self.cash -= sol  # reserve until the next account snapshot
        return True

    def make_sell(self, orders, mint, token_amount):
        if token_amount <= 0 or mint in self.pending_mints:
            return False
        cid = self.next_id("s")
        orders.append({
            "side": "sell", "client_id": cid, "mint": mint,
            "token_amount": str(int(token_amount)),
            "max_slippage_bps": 10000,
        })
        self.pending[cid] = {"mint": mint, "side": "sell", "kind": "exit"}
        self.pending_mints[mint] = self.pending_mints.get(mint, 0) + 1
        return True

    def open_slots_used(self):
        held = set(self.account_pos)
        intended = set(self.positions)
        pending_buys = {p["mint"] for p in self.pending.values()
                        if p["side"] == "buy"}
        return len(held | intended | pending_buys)

    def main_cost_total(self):
        total = 0.0
        for mint, (tok, cost) in self.account_pos.items():
            pos = self.positions.get(mint)
            if pos is None or pos.kind == "main":
                total += cost
        for p in self.pending.values():
            if p["side"] == "buy" and p["kind"] == "main":
                total += 0.3
        return total

    # -- decisions ----------------------------------------------------------
    def decide_exits(self, orders):
        elapsed = self.elapsed()
        eq = self.equity()
        if self.peak_equity is None or eq > self.peak_equity:
            self.peak_equity = eq
        dd_ratio = eq / self.peak_equity if self.peak_equity else 1.0
        for mint in sorted(self.account_pos):
            tok, cost = self.account_pos[mint]
            c = self.coins.get(mint)
            pos = self.positions.get(mint)
            if pos is None:
                pos = Position(mint, "main", self.now)
                self.positions[mint] = pos
            if c is not None and c.complete:
                continue  # harness force-closes completed coins
            value = self.realizable(c, tok)
            ratio = value / cost if cost > 0 and value > 0 else 1.0
            if ratio > pos.peak_ratio:
                pos.peak_ratio = ratio
            leave = pos.exit_wanted
            if pos.kind == "probe":
                leave = True
            elif elapsed >= FLATTEN_AFTER:
                leave = True
            elif ratio <= STOP_RATIO:
                leave = True
            elif pos.peak_ratio >= 1.10:
                # Momentum on these curves decays in minutes: bank the
                # move with a tight trail, loosening only for big runs.
                trail = 0.24 if pos.peak_ratio < 1.5 else \
                    0.28 if pos.peak_ratio < 2.5 else 0.32
                if ratio <= pos.peak_ratio * (1.0 - trail):
                    leave = True
            held_for = self.now - pos.opened
            if not leave and pos.kind == "main":
                if held_for > HOLD_HARD and ratio < 2.0:
                    leave = True
                elif held_for > HOLD_SOFT and ratio < 1.05:
                    leave = True
                elif c is not None:
                    flow = self.window_stats(c, 60.0)
                    if flow["net"] < -0.4 and \
                            flow["sell_sol"] > 1.4 * flow["buy_sol"] and \
                            ratio < 1.2:
                        leave = True
                    elif flow["biggest_sell"] > 0.30 * max(c.real_sol, 1.0) \
                            and ratio < 1.2:
                        leave = True
                if dd_ratio < DD_SHED and ratio < 1.0:
                    leave = True
            if leave:
                pos.exit_wanted = True
                if self.make_sell(orders, mint, tok):
                    if c is not None and pos.kind == "main":
                        # A banked winner may run again soon; a stopped
                        # coin stays on the bench much longer.
                        pause = 300.0 if ratio > 1.08 else ENTRY_COOLDOWN
                        c.cooldown_until = self.now + pause
        # Forget positions that are fully closed and have nothing pending.
        for mint in list(self.positions):
            if mint not in self.account_pos and \
                    mint not in self.pending_mints:
                pos = self.positions[mint]
                if pos.exit_wanted or pos.buy_filled_sol > 0:
                    del self.positions[mint]

    def entry_score(self, c):
        """Return a score if the coin is a selective-momentum entry."""
        age = self.now - (c.created if c.created else c.first_seen)
        if age < 35.0 or c.complete or c.real_sol < 4.0 or c.real_sol > 65.0:
            return None
        if c.entries >= MAX_ENTRIES_PER_MINT or self.now < c.cooldown_until:
            return None
        flow = self.window_stats(c, 90.0)
        if flow["net"] < 0.6 or flow["buy_sol"] < 1.0:
            return None
        if flow["buys"] < 7 or flow["buyers"] < 5:
            return None
        if flow["sell_sol"] > 0.45 * flow["buy_sol"]:
            return None
        if flow["top_share"] > 0.45:
            return None
        if self.top_holder_share(c) > 0.32:
            return None
        change, near_peak = self.price_change(c, 120.0)
        if change < 0.07 or change > 2.0 or near_peak < 0.88:
            return None
        recent = self.window_stats(c, 30.0)
        if recent["net"] < 0.15 or recent["net"] < 0.18 * flow["net"]:
            return None
        # Strength per unit of reserve, breadth, and a clean tape.
        score = (flow["net"] / max(c.real_sol, 1.0)) * 10.0
        score += min(flow["buyers"], 30) * 0.05
        score += min(change, 0.8) * 1.5
        score -= flow["sell_sol"] / max(flow["buy_sol"], 0.01)
        return score

    def decide_entries(self, orders, touched):
        elapsed = self.elapsed()
        if elapsed >= NO_NEW_MAIN_AFTER:
            return
        eq = self.equity()
        if self.peak_equity and eq / self.peak_equity < DD_NO_NEW:
            return
        candidates = []
        for mint in touched:
            c = self.coins.get(mint)
            if c is None or mint in self.positions or mint in self.pending_mints:
                continue
            if self.now - c.last_eval < 4.0:
                continue
            c.last_eval = self.now
            score = self.entry_score(c)
            if score is not None:
                candidates.append((-score, mint))
        candidates.sort()
        for _neg, mint in candidates:
            if len(orders) >= 6:
                break
            if self.open_slots_used() >= self.max_positions:
                break
            if self.main_cost_total() >= MAX_TOTAL_COST:
                break
            c = self.coins[mint]
            first = min(0.80, self.order_cap_sol(c))
            if first < 0.04:
                continue
            pos = Position(mint, "main", self.now)
            if self.make_buy(orders, c, first, "main"):
                self.positions[mint] = pos
                c.entries += 1

    def decide_adds(self, orders):
        elapsed = self.elapsed()
        if elapsed >= NO_NEW_MAIN_AFTER:
            return
        eq = self.equity()
        if self.peak_equity and eq / self.peak_equity < DD_NO_NEW:
            return
        for mint in sorted(self.account_pos):
            if len(orders) >= 8:
                break
            pos = self.positions.get(mint)
            if pos is None or pos.kind != "main" or pos.exit_wanted:
                continue
            if pos.adds >= MAX_ADDS or mint in self.pending_mints:
                continue
            if self.now - pos.last_add < ADD_INTERVAL:
                continue
            tok, cost = self.account_pos[mint]
            c = self.coins.get(mint)
            if c is None or c.complete or c.real_sol > 72.0:
                continue
            # Young coins can still be one wallet's exit liquidity:
            # cap size until the coin has some age and distribution.
            age = self.now - (c.created if c.created else c.first_seen)
            cap_cost = MAX_MAIN_COST if age > 900.0 else \
                2.8 if age > 600.0 else 1.8
            if self.top_holder_share(c) > 0.25:
                cap_cost = min(cap_cost, 1.0)
            if cost >= cap_cost or self.main_cost_total() >= MAX_TOTAL_COST:
                continue
            value = self.realizable(c, tok)
            ratio = value / cost if cost > 0 and value > 0 else 0.0
            if ratio < 1.0:
                continue
            flow = self.window_stats(c, 60.0)
            if flow["net"] < 0.5 or flow["sell_sol"] > 0.55 * flow["buy_sol"]:
                continue
            _change, near_peak = self.price_change(c, 180.0)
            if near_peak < 0.88:
                continue
            want = min(1.00, cap_cost - cost,
                       MAX_TOTAL_COST - self.main_cost_total())
            if want >= 0.04 and self.make_buy(orders, c, want, "main"):
                pos.adds += 1
                pos.last_add = self.now

    def decide_probe(self, orders):
        elapsed = self.elapsed()
        if elapsed >= FLATTEN_AFTER - 600.0:
            return
        pending_probes = sum(1 for p in self.pending.values()
                             if p["kind"] == "probe")
        held_probes = sum(1 for p in self.positions.values()
                          if p.kind == "probe")
        done = len(self.round_trips)
        desired = PROBE_TARGET * (1.0 - math.exp(-elapsed / 2400.0))
        if done + pending_probes + held_probes >= max(desired, 0.0):
            if done >= PROBE_TARGET:
                return
            if elapsed < 4.5 * 3600:
                return
        if pending_probes or held_probes:
            return
        behind = desired - done
        gap = 6.0 if behind > 3 else 15.0
        if self.now - self.last_probe_buy < gap:
            return
        if self.open_slots_used() >= self.max_positions:
            return
        if self.now - self.last_probe_scan < 10.0:
            return
        self.last_probe_scan = self.now
        # If the schedule is badly behind late in the window, accept a
        # thinner probe coin rather than miss the guardrail outright.
        desperate = behind > 8 and elapsed > 7200.0
        min_real = 3.0 if desperate else 5.0
        min_age = 30.0 if desperate else 60.0
        max_holder = 0.50 if desperate else 0.40
        min_trades = 1 if desperate else 2
        best = None
        for mint, c in self.coins.items():
            if mint in self.positions or mint in self.pending_mints:
                continue
            if mint in self.round_trips or c.complete:
                continue
            if c.real_sol < min_real or c.real_sol > 78.0:
                continue
            if self.now - c.last_seen > 240.0:
                continue
            if self.top_holder_share(c) > max_holder:
                continue
            age = self.now - (c.created if c.created else c.first_seen)
            if age < min_age:
                continue
            flow = self.window_stats(c, 90.0)
            if flow["buys"] + flow["sells"] < min_trades or flow["net"] < -0.3:
                continue
            if flow["sell_sol"] > flow["buy_sol"] + 0.3:
                continue
            change, _np = self.price_change(c, 90.0)
            if abs(change) > 0.40:
                continue
            rank = (flow["buys"] + flow["sells"]) / (1.0 + abs(flow["net"]))
            rank += min(c.real_sol, 40.0) * 0.02
            key = (-rank, mint)
            if best is None or key < best[0]:
                best = (key, c)
        if best is not None:
            c = best[1]
            pos = Position(c.mint, "probe", self.now)
            if self.make_buy(orders, c, PROBE_SOL, "probe"):
                self.positions[c.mint] = pos
                self.last_probe_buy = self.now

    # -- batch --------------------------------------------------------------
    def on_batch(self, msg):
        slot = msg.get("slot")
        self.note_time(slot, 0)
        if self.elapsed() > FLATTEN_AFTER and not self.account_pos \
                and not self.pending:
            # Window over and flat: no order can follow, so skip the
            # bookkeeping for the remaining batches entirely.
            self.positions.clear()
            return {"type": "reply", "seq": msg.get("seq", 0), "orders": []}
        touched = []
        seen = set()
        for ev in msg.get("events") or []:
            self.on_event(ev)
            mint = ev.get("mint")
            if mint and mint not in seen:
                seen.add(mint)
                touched.append(mint)
        for mark in msg.get("marks") or []:
            self.on_mark(mark)
        account = msg.get("account") or {}
        if account.get("cash_lamports") is not None:
            self.cash = int(account["cash_lamports"]) / LAMPORTS
        self.account_pos = {}
        for p in account.get("positions") or []:
            self.account_pos[p["mint"]] = (
                float(p["token_amount"]),
                int(p["cost_lamports"]) / LAMPORTS,
            )
        for fill in msg.get("fills") or []:
            self.on_fill(fill)
        orders = []
        self.decide_exits(orders)
        self.decide_adds(orders)
        self.decide_entries(orders, touched)
        if len(orders) < 8:
            self.decide_probe(orders)
        return {"type": "reply", "seq": msg.get("seq", 0),
                "orders": orders[: self.max_orders]}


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
            bot.on_hello(msg)
        elif kind == "batch":
            reply = bot.on_batch(msg)
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
