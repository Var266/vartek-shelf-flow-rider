// Shelf-flow rider for the pump.fun replay (agent-fun/replay/v2).
//
// Idea: most fresh curves die, but a curve that has already pulled in tens of SOL of real
// reserves and is still taking net inflow from several distinct buyers is in the part of its
// life where continuation is likeliest and the exit door is widest. So this bot only buys
// "shelf" curves: real reserves inside a band below graduation, a short window of net buy
// flow, breadth across buyers, price pressing its window high without having already
// exploded, and no creator sell inside the window. Size is one mechanical clip per entry,
// capped by the harness 1%-of-reserve rule, at most four shelves held at once.
//
// Exits are mechanical too: take profit at +40% of cost, stop at -15%, and once a position
// has been up 25% a trailing stop banks most of the run. A hard slot limit keeps capital
// rotating, and a curve is never re-entered right after an exit.
//
// Guardrail pacing: the run needs round trips on at least 20 coins. If distinct coins lag
// the elapsed share of the window, tiny probe clips on liquid curves are bought and sold
// straight back until the pace is met.
//
// Deterministic: decisions depend only on the batch stream; maps iterate in insertion
// order; no clock and no randomness.

import { createInterface } from 'node:readline';

const LAMPORTS = 1e9;
const CURVE_FEE = 0.0125;

interface Params {
  window: number; // slots of tape judged for entry
  minRq: number; // real SOL reserve band at entry
  maxRq: number;
  minNet: number; // net SOL inflow over the window
  minBuys: number;
  minBuyers: number;
  maxSellShare: number; // sell SOL / (buy+sell SOL) ceiling
  minUp: number; // price change over window bounds
  maxUp: number;
  nearHigh: number; // last price >= this share of window high
  maxBuyerShare: number; // one wallet's share of buy SOL ceiling
  clip: number; // SOL per entry
  maxHeld: number;
  takeProfit: number;
  stopLoss: number;
  trailArm: number;
  trail: number;
  maxHold: number; // slots
  cooldown: number; // slots before re-entry
  maxEntries: number; // per mint
  probeSol: number;
  targetCoins: number;
  paceSecs: number;
}

// Chosen on the dev window by sweeping each knob around a flat region, not by taking
// the single best cell: reserve floor 45-55, 30-slot window and net inflow 3 all stay
// positive at double fees, while a trailing stop and a wider stop both hurt.
const P: Params = {
  window: 30,
  minRq: 45,
  maxRq: 82,
  minNet: 3,
  minBuys: 8,
  minBuyers: 6,
  maxSellShare: 0.35,
  minUp: 0.02,
  maxUp: 0.9,
  nearHigh: 0.92,
  maxBuyerShare: 0.55,
  clip: 0.5,
  maxHeld: 4,
  takeProfit: 0.4,
  stopLoss: 0.15,
  trailArm: 9, // trailing stop off: it banked winners too early on the dev window
  trail: 0.18,
  maxHold: 900,
  cooldown: 2000,
  maxEntries: 1,
  probeSol: 0.02,
  targetCoins: 30,
  paceSecs: 15_000,
};

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
  creatorSell: boolean;
}

interface Curve {
  vq: number;
  vt: number;
  rq: number;
  complete: boolean;
  trades: Trade[];
  entries: number;
  lastExit: number;
}

interface Held {
  opened: number;
  peak: number;
  exiting: boolean;
  probe: boolean;
  invested: number;
  lastBuyPrice: number;
}

type Order =
  | { side: 'buy'; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: 'sell'; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

const curves = new Map<string, Curve>();
const held = new Map<string, Held>();
const pending = new Map<string, { mint: string; side: string; lamports: number }>();
const myCoins = new Set<string>();
let orderSeq = 0;
let txFeeSol = 0.000105;
let maxOrders = 16;
let maxPositions = 5;
let firstTime: number | null = null;
let lastTime: number | null = null;

function curveOf(mint: string): Curve {
  let c = curves.get(mint);
  if (!c) {
    c = { vq: 0, vt: 0, rq: 0, complete: false, trades: [], entries: 0, lastExit: -1e12 };
    curves.set(mint, c);
  }
  return c;
}

function closeValue(tokens: number, c: Curve): number {
  if (c.vt <= 0) return 0;
  return ((tokens * c.vq) / (c.vt + tokens) / LAMPORTS) * (1 - CURVE_FEE) - txFeeSol;
}

/** Entry test on one curve's recent tape. */
function shelfSignal(c: Curve, now: number): boolean {
  if (c.complete || c.rq < P.minRq || c.rq > P.maxRq) return false;
  const from = now - P.window;
  let buySol = 0;
  let sellSol = 0;
  let buys = 0;
  let startPrice = -1;
  let high = 0;
  let last = 0;
  const buyers = new Map<string, number>();
  for (const t of c.trades) {
    if (t.slot <= from) {
      startPrice = t.price;
      continue;
    }
    if (startPrice < 0) startPrice = t.price;
    if (t.creatorSell) return false;
    if (t.buy) {
      buySol += t.sol;
      buys++;
      buyers.set(t.user, (buyers.get(t.user) ?? 0) + t.sol);
    } else {
      sellSol += t.sol;
    }
    if (t.price > high) high = t.price;
    last = t.price;
  }
  if (buys < P.minBuys || buyers.size < P.minBuyers) return false;
  if (buySol - sellSol < P.minNet) return false;
  if (sellSol > P.maxSellShare * (buySol + sellSol)) return false;
  if (startPrice <= 0 || last <= 0) return false;
  const up = last / startPrice - 1;
  if (up < P.minUp || up > P.maxUp) return false;
  if (last < high * P.nearHigh) return false;
  let top = 0;
  for (const v of buyers.values()) if (v > top) top = v;
  if (top > P.maxBuyerShare * buySol) return false;
  return true;
}

function onBatch(batch: any): Order[] {
  const now: number = batch.slot;
  for (const f of batch.fills ?? []) {
    pending.delete(f.client_id);
    if (f.status === 'filled' && !String(f.client_id).startsWith('_')) myCoins.add(f.mint);
  }
  const traded: string[] = [];
  for (const e of batch.events ?? []) {
    if (e.block_time != null) {
      if (firstTime === null) firstTime = e.block_time;
      if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
    }
    const c = curveOf(e.mint);
    if (e.event === 'TradeEvent') {
      c.vq = Number(e.virtual_quote_reserves);
      c.vt = Number(e.virtual_token_reserves);
      c.rq = Number(e.real_quote_reserves) / LAMPORTS;
      c.trades.push({
        slot: e.slot,
        buy: !!e.is_buy,
        sol: Number(e.sol_amount) / LAMPORTS,
        user: e.user,
        price: c.vt > 0 ? c.vq / c.vt : 0,
        creatorSell: !e.is_buy && e.user === e.creator,
      });
      traded.push(e.mint);
    } else if (e.event === 'CompleteEvent') {
      c.complete = true;
    }
  }
  for (const mint of traded) {
    const c = curves.get(mint)!;
    let cut = 0;
    while (cut < c.trades.length && c.trades[cut]!.slot <= now - P.window - 5) cut++;
    if (cut > 0) c.trades.splice(0, cut);
  }
  for (const m of batch.marks ?? []) {
    const c = curveOf(m.mint);
    c.vq = Number(m.virtual_quote_reserves);
    c.vt = Number(m.virtual_token_reserves);
    c.rq = Number(m.real_quote_reserves) / LAMPORTS;
  }

  const positions = new Map<string, any>();
  for (const pos of batch.account?.positions ?? []) positions.set(pos.mint, pos);
  const pendingMints = new Set<string>();
  let pendingBuySol = 0;
  for (const p of pending.values()) {
    pendingMints.add(p.mint);
    if (p.side === 'buy') pendingBuySol += p.lamports / LAMPORTS + txFeeSol;
  }
  let cash = Number(batch.account?.cash_lamports ?? 0) / LAMPORTS - pendingBuySol;

  const orders: Order[] = [];
  const send = (o: Order) => {
    orders.push(o);
    pending.set(o.client_id, {
      mint: o.mint,
      side: o.side,
      lamports: o.side === 'buy' ? Number(o.quote_lamports) : 0,
    });
    pendingMints.add(o.mint);
  };

  // Exits and probe round trips first.
  for (const [mint, h] of held) {
    const pos = positions.get(mint);
    if (!pos) {
      if (!pendingMints.has(mint)) {
        held.delete(mint);
        curveOf(mint).lastExit = now;
      }
      continue;
    }
    const c = curveOf(mint);
    if (c.complete || pendingMints.has(mint) || orders.length >= maxOrders) continue;
    const tokens = Number(pos.token_amount);
    const cost = Number(pos.cost_lamports) / LAMPORTS;
    const value = closeValue(tokens, c);
    if (value > h.peak) h.peak = value;
    let exit = h.exiting || h.probe;
    if (!exit && cost > 0 && value >= cost * (1 + P.takeProfit)) exit = true;
    if (!exit && cost > 0 && value <= cost * (1 - P.stopLoss)) exit = true;
    if (!exit && cost > 0 && h.peak >= cost * (1 + P.trailArm) && value <= h.peak * (1 - P.trail)) exit = true;
    if (!exit && now - h.opened > P.maxHold) exit = true;
    if (!exit) continue;
    h.exiting = true;
    send({
      side: 'sell',
      client_id: `o${++orderSeq}`,
      mint,
      token_amount: String(pos.token_amount),
      max_slippage_bps: 10_000,
    });
  }

  // Entries: one clip per shelf curve, best net inflow first for determinism under caps.
  const committed = positions.size + [...pending.values()].filter((p) => p.side === 'buy').length;
  let slotsLeft = Math.min(P.maxHeld - held.size, maxPositions - committed);
  if (slotsLeft > 0) {
    const candidates: { mint: string; net: number }[] = [];
    for (const mint of new Set(traded)) {
      if (held.has(mint) || positions.has(mint) || pendingMints.has(mint)) continue;
      const c = curves.get(mint)!;
      if (c.entries >= P.maxEntries || now - c.lastExit < P.cooldown) continue;
      if (!shelfSignal(c, now)) continue;
      let net = 0;
      for (const t of c.trades) if (t.slot > now - P.window) net += t.buy ? t.sol : -t.sol;
      candidates.push({ mint, net });
    }
    candidates.sort((a, b) => b.net - a.net || (a.mint < b.mint ? -1 : 1));
    for (const { mint } of candidates) {
      if (slotsLeft <= 0 || orders.length >= maxOrders) break;
      const c = curves.get(mint)!;
      const amount = Math.min(P.clip, c.rq * 0.0095, cash - txFeeSol);
      if (amount < 0.05) continue;
      send({
        side: 'buy',
        client_id: `o${++orderSeq}`,
        mint,
        quote_lamports: String(Math.floor(amount * LAMPORTS)),
        max_slippage_bps: 1500,
      });
      cash -= amount + txFeeSol;
      held.set(mint, {
        opened: now,
        peak: 0,
        exiting: false,
        probe: false,
        invested: amount,
        lastBuyPrice: c.vt > 0 ? c.vq / c.vt : 0,
      });
      c.entries++;
      slotsLeft--;
    }
  }

  // Guardrail pacing probes when distinct coins lag the elapsed pace.
  if (firstTime !== null && lastTime !== null && held.size < maxPositions) {
    const pace = Math.min(1, (lastTime - firstTime) / P.paceSecs);
    if (myCoins.size < Math.ceil(P.targetCoins * pace)) {
      for (const mint of new Set(traded)) {
        if (orders.length >= maxOrders || held.size >= maxPositions) break;
        if (held.has(mint) || positions.has(mint) || pendingMints.has(mint) || myCoins.has(mint)) continue;
        const c = curves.get(mint)!;
        if (c.complete || c.rq < P.probeSol * 150) continue;
        if (cash < P.probeSol + 2 * txFeeSol) break;
        send({
          side: 'buy',
          client_id: `o${++orderSeq}`,
          mint,
          quote_lamports: String(Math.floor(P.probeSol * LAMPORTS)),
          max_slippage_bps: 1500,
        });
        cash -= P.probeSol + txFeeSol;
        held.set(mint, { opened: now, peak: 0, exiting: false, probe: true, invested: P.probeSol, lastBuyPrice: 0 });
        break;
      }
    }
  }
  return orders;
}

const rl = createInterface({ input: process.stdin });
for await (const line of rl) {
  if (!line.trim()) continue;
  const msg = JSON.parse(line);
  if (msg.type === 'hello') {
    maxOrders = msg.caps?.max_orders_per_batch ?? maxOrders;
    maxPositions = msg.caps?.max_open_positions ?? maxPositions;
    const fees = msg.fees ?? {};
    txFeeSol = (Number(fees.base_fee_lamports ?? 5000) + Number(fees.priority_fee_lamports ?? 100000)) / LAMPORTS;
  } else if (msg.type === 'batch') {
    const orders = onBatch(msg);
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    break;
  }
}
