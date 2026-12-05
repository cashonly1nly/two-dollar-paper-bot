// two-dollar-paper-bot — deterministic paper scalper for the
// agent-fun/replay/v2 harness (make.fun pump.fun replay).
//
// How the wire works: the harness streams one JSON line per message on
// stdin. First comes a `hello` handshake (capital, caps, fees, seed),
// then one `batch` per slot carrying that slot's chain events, marks,
// fills and account snapshot, and finally `done`. The bot must answer
// every `batch` with exactly one `reply` line on stdout holding the
// `orders` it wants placed for that slot. Nothing else may go to
// stdout; diagnostics go to stderr.
//
// Strategy — early-momentum scalping on young bonding curves:
//   * Price of a coin = virtual_quote_reserves / virtual_token_reserves.
//   * Enter only in a coin's first 20 trades, when its price is +1–25%
//     above creation, up >=2% over the last 3 trades, and >=80% of the
//     recent SOL volume is buys. Old coins are never chased.
//   * 0.05 SOL per coin, at most 5 open positions, one pending buy per
//     mint, 2% max slippage on buys so a runaway entry is refused.
//   * Exit on the first of: +20% take-profit, -6% stop-loss, -6%
//     trailing stop from the peak since entry, or 1800 slots held.
//     After an exit the coin rests 600 slots before it can re-enter.
// Fully deterministic: no clock, no randomness, no environment reads —
// the same replay always yields the same action log.

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS = 10_000n;

// --- strategy parameters ---
const STAKE = LAMPORTS_PER_SOL / 20n; // 0.05 SOL per entry
const MIN_CAP = LAMPORTS_PER_SOL / 50n; // size cap must allow >= 0.02 SOL
const MIN_TRADES = 1; // may trigger from the very first trade
const MAX_TRADES_ENTER = 20; // young coins only
const MOMENTUM_LOOKBACK = 3; // trades back for the momentum read
const MOMENTUM_MIN_BPS = 200; // +2% over the lookback
const MOMENTUM_MAX_BPS = 2500; // never chase > +25%
const RISE_MIN_BPS = 100; // >= +1% above creation price
const RISE_MAX_BPS = 2500; // <= +25% above creation price
const VOLUME_LOOKBACK = 10; // trades back for the buy-share read
const BUY_SHARE_MIN_BPS = 8000; // >= 80% of recent SOL volume is buys
const TAKE_PROFIT_BPS = 2000; // +20% vs entry basis
const STOP_LOSS_BPS = 600; // -6% vs entry basis
const TRAILING_BPS = 600; // -6% from the peak since entry
const MAX_HOLD_SLOTS = 1800; // ~12 minutes of slots
const COOLDOWN_SLOTS = 600; // rest after an exit before re-entry
const BUY_SLIPPAGE_BPS = 200; // 2%: refuse a fill that ran past the price
const SELL_SLIPPAGE_BPS = 5000; // 50%: exits must execute
const PRICE_KEEP = 12; // recent trade prices kept per coin

type U64 = string;

interface TradeEvent {
  event: "TradeEvent";
  mint: string;
  sol_amount: U64;
  is_buy: boolean;
  virtual_quote_reserves: U64;
  virtual_token_reserves: U64;
  real_quote_reserves: U64;
  slot: number;
}

interface CreateEvent {
  event: "CreateEvent";
  mint: string;
  virtual_quote_reserves: U64;
  virtual_token_reserves: U64;
  slot: number;
}

interface CompleteEvent {
  event: "CompleteEvent";
  mint: string;
  slot: number;
}

type ChainEvent = TradeEvent | CreateEvent | CompleteEvent;

interface Mark {
  mint: string;
  slot: number;
  virtual_quote_reserves: U64;
  virtual_token_reserves: U64;
  real_quote_reserves: U64;
}

interface Fill {
  client_id: string;
  mint: string;
  side: "buy" | "sell";
  status: "filled" | "rejected" | "failed";
  decided_slot: number;
  slot: number;
  quote_lamports: U64;
  token_amount: U64;
}

interface Position {
  mint: string;
  token_amount: U64;
  cost_lamports: U64;
}

interface Hello {
  type: "hello";
  protocol: string;
  seed: U64;
  capital: { lamports: U64 };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: U64;
    priority_fee_lamports: U64;
    failed_tx_bps: number;
  };
}

interface Batch {
  type: "batch";
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: { cash_lamports: U64; positions: Position[] };
}

interface Done {
  type: "done";
  seq: number;
  reason: string;
  account: { cash_lamports: U64; positions: Position[] };
}

interface BuyOrder {
  side: "buy";
  client_id: string;
  mint: string;
  quote_lamports: string;
  max_slippage_bps: number;
}

interface SellOrder {
  side: "sell";
  client_id: string;
  mint: string;
  token_amount: string;
  max_slippage_bps: number;
}

type Order = BuyOrder | SellOrder;

// Per-coin tape: the recent price path and buy/sell volume split.
interface Tape {
  mint: string;
  createdSlot: number | null;
  complete: boolean;
  trades: number;
  prices: number[]; // latest trade prices, lamports per token
  buyVol: bigint[]; // SOL volume of buys over the last VOLUME_LOOKBACK trades
  sellVol: bigint[]; // SOL volume of sells over the same window
  realQuote: bigint; // latest real SOL reserves (the size-cap base)
  createPrice: number; // price at the CreateEvent, 0 when unseen
  price: number; // latest known price
  priceSlot: number; // slot the latest price follows
  lastExitSlot: number; // slot of our last exit here, -1 when never
}

// A position we hold, with entry basis and running peak price.
interface OpenTrade {
  mint: string;
  basis: number; // cost basis, lamports per token (fees included)
  entrySlot: number;
  peak: number; // highest price seen since entry
}

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function bpsChange(now: number, then: number): number {
  if (then <= 0 || now <= 0) return 0;
  return Math.floor(((now - then) / then) * 10_000);
}

// --- the bot: folds each batch into state, then decides its orders ---

class PaperScalper {
  private hello: Hello | null = null;
  private cash = 0n;
  private tapes = new Map<string, Tape>();
  private open = new Map<string, OpenTrade>();
  // Orders sent and not yet reported back in a fill, by client_id.
  private inFlight = new Map<string, { mint: string; side: "buy" | "sell"; amount: bigint }>();
  private buyPending = new Map<string, string>(); // mint -> client_id of buy in flight
  private sellPending = new Set<string>(); // mints with a sell in flight
  private nextId = 1;
  private seq = -1;
  private slot = -1;

  private feePerOrder(): bigint {
    const h = this.hello as Hello;
    return BigInt(h.fees.base_fee_lamports) + BigInt(h.fees.priority_fee_lamports);
  }

  private freshId(): string {
    return `o${this.nextId++}`;
  }

  private tape(mint: string): Tape {
    let t = this.tapes.get(mint);
    if (t === undefined) {
      t = {
        mint,
        createdSlot: null,
        complete: false,
        trades: 0,
        prices: [],
        buyVol: [],
        sellVol: [],
        realQuote: 0n,
        createPrice: 0,
        price: 0,
        priceSlot: -1,
        lastExitSlot: -1,
      };
      this.tapes.set(mint, t);
    }
    return t;
  }

  // Size cap for this batch's buys on one mint: bps of real SOL reserve.
  private buyCap(mint: string): bigint {
    const h = this.hello as Hello;
    const t = this.tapes.get(mint);
    if (t === undefined || t.complete) return 0n;
    return (t.realQuote * BigInt(h.caps.max_order_bps_of_real_reserve)) / BPS;
  }

  // Cash minus what in-flight orders will take if they resolve.
  private spendable(): bigint {
    let reserved = 0n;
    for (const p of this.inFlight.values()) {
      reserved += this.feePerOrder();
      if (p.side === "buy") reserved += p.amount;
    }
    return this.cash - reserved;
  }

  private committed(): number {
    const mints = new Set<string>(this.open.keys());
    for (const mint of this.buyPending.keys()) mints.add(mint);
    return mints.size;
  }

  private track(orders: Order[]): void {
    for (const o of orders) {
      const amount = o.side === "buy" ? BigInt(o.quote_lamports) : BigInt(o.token_amount);
      this.inFlight.set(o.client_id, { mint: o.mint, side: o.side, amount });
      if (o.side === "buy") this.buyPending.set(o.mint, o.client_id);
      else this.sellPending.add(o.mint);
    }
  }

  onHello(hello: Hello): void {
    this.hello = hello;
    this.cash = BigInt(hello.capital.lamports);
  }

  // One batch: fold fills, account, marks and events, then decide orders.
  onBatch(batch: Batch): Order[] {
    const h = this.hello as Hello;
    this.seq = batch.seq;
    this.slot = batch.slot;

    // 1. Fills resolve in-flight orders. A filled sell marks the coin's
    //    cooldown start; harness closes (_complete_/_flatten_/_writeoff_)
    //    never appear here because they carry no client_id we sent.
    for (const f of batch.fills) {
      const p = this.inFlight.get(f.client_id);
      if (p === undefined) continue;
      this.inFlight.delete(f.client_id);
      if (f.side === "buy") this.buyPending.delete(f.mint);
      else this.sellPending.delete(f.mint);
      if (f.side === "sell" && f.status === "filled") {
        const t = this.tapes.get(f.mint);
        if (t !== undefined) t.lastExitSlot = this.slot;
      }
    }

    // 2. The account snapshot is authoritative for cash and holdings.
    this.cash = BigInt(batch.account.cash_lamports);
    const held = new Map<string, Position>();
    for (const p of batch.account.positions) held.set(p.mint, p);

    // 3. Marks refresh the latest reserves (and price) of held or pending
    //    coins. Older marks are ignored so a stale price never overwrites
    //    a newer one.
    for (const m of batch.marks) {
      const t = this.tape(m.mint);
      if (m.slot < t.priceSlot) continue;
      t.realQuote = BigInt(m.real_quote_reserves);
      t.price = priceOf(BigInt(m.virtual_quote_reserves), BigInt(m.virtual_token_reserves));
      t.priceSlot = m.slot;
    }

    // 4. Fold the batch's events in chain order; remember which mints
    //    traded, in first-trade order, for the entry scan below.
    const traded: string[] = [];
    const seenTraded = new Set<string>();
    for (const e of batch.events) {
      const t = this.tape(e.mint);
      if (e.event === "CreateEvent") {
        t.createdSlot = e.slot;
        t.realQuote = 0n;
        t.price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        t.createPrice = t.price;
        t.priceSlot = e.slot;
      } else if (e.event === "TradeEvent") {
        t.trades += 1;
        t.realQuote = BigInt(e.real_quote_reserves);
        const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        t.price = p;
        t.priceSlot = e.slot;
        t.prices.push(p);
        if (t.prices.length > PRICE_KEEP) t.prices.shift();
        const vol = BigInt(e.sol_amount);
        if (e.is_buy) {
          t.buyVol.push(vol);
          t.sellVol.push(0n);
        } else {
          t.buyVol.push(0n);
          t.sellVol.push(vol);
        }
        if (t.buyVol.length > VOLUME_LOOKBACK) {
          t.buyVol.shift();
          t.sellVol.shift();
        }
        if (!seenTraded.has(e.mint)) {
          seenTraded.add(e.mint);
          traded.push(e.mint);
        }
      } else {
        // CompleteEvent: the curve migrated; the harness closes positions.
        t.complete = true;
        this.open.delete(e.mint);
      }
    }

    // 5. Sync open trades with holdings: a fresh position gets its basis
    //    from cost / tokens (fees included); a closed one drops out.
    for (const mint of [...this.open.keys()]) {
      if (!held.has(mint)) this.open.delete(mint);
    }
    for (const [mint, p] of held) {
      if (this.open.has(mint)) continue;
      const tokens = BigInt(p.token_amount);
      if (tokens === 0n) continue;
      const basis = Number(BigInt(p.cost_lamports)) / Number(tokens);
      const now = this.tape(mint).price;
      this.open.set(mint, {
        mint,
        basis,
        entrySlot: this.slot,
        peak: Math.max(basis, now),
      });
    }
    // Keep each running peak current with the latest price.
    for (const trade of this.open.values()) {
      const t = this.tapes.get(trade.mint);
      if (t !== undefined && t.price > trade.peak) trade.peak = t.price;
    }

    const orders: Order[] = [];
    const maxOrders = h.caps.max_orders_per_batch;

    // 6. Exits first: take-profit, stop-loss, trailing stop, or max hold —
    //    whichever fires first sells the whole position.
    for (const [mint, trade] of this.open) {
      if (orders.length >= maxOrders) break;
      if (this.sellPending.has(mint)) continue;
      const t = this.tapes.get(mint);
      if (t === undefined || t.complete || t.price <= 0) continue;
      const p = held.get(mint);
      if (p === undefined) continue;
      const moveBps = bpsChange(t.price, trade.basis);
      // Pullback measured against the peak itself, not the current price.
      const pullbackBps =
        trade.peak > 0 ? Math.floor(((trade.peak - t.price) / trade.peak) * 10_000) : 0;
      const heldSlots = this.slot - trade.entrySlot;
      const takeProfit = moveBps >= TAKE_PROFIT_BPS;
      const stopLoss = moveBps <= -STOP_LOSS_BPS;
      const trailing = trade.peak > trade.basis && pullbackBps >= TRAILING_BPS;
      const timedOut = heldSlots >= MAX_HOLD_SLOTS;
      if (takeProfit || stopLoss || trailing || timedOut) {
        orders.push({
          side: "sell",
          client_id: this.freshId(),
          mint,
          token_amount: p.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
      }
    }

    // 7. Entries: young coins showing their first signs of life — price
    //    above its creation level, ticking up over the last few trades,
    //    and buy-side volume dominating. Never chase an old coin's run-up.
    let free = this.spendable();
    let room = h.caps.max_open_positions - this.committed();
    for (const mint of traded) {
      if (orders.length >= maxOrders || room <= 0) break;
      const t = this.tapes.get(mint) as Tape;
      if (t.complete || this.open.has(mint) || this.buyPending.has(mint)) continue;
      if (t.trades < MIN_TRADES || t.trades > MAX_TRADES_ENTER) continue;
      if (t.prices.length < MOMENTUM_LOOKBACK) continue;
      if (t.lastExitSlot >= 0 && this.slot - t.lastExitSlot < COOLDOWN_SLOTS) continue;
      const now = t.prices[t.prices.length - 1];
      const then = t.prices[t.prices.length - MOMENTUM_LOOKBACK];
      const momentumBps = bpsChange(now, then);
      if (momentumBps < MOMENTUM_MIN_BPS || momentumBps > MOMENTUM_MAX_BPS) continue;
      // Still above where the coin was created: no buying one that gave
      // back its opening move, and none whose opening move is spent.
      if (t.createPrice > 0) {
        const riseBps = bpsChange(now, t.createPrice);
        if (riseBps < RISE_MIN_BPS || riseBps > RISE_MAX_BPS) continue;
      }
      let buy = 0n;
      let sell = 0n;
      for (let i = 0; i < t.buyVol.length; i++) {
        buy += t.buyVol[i];
        sell += t.sellVol[i];
      }
      const total = buy + sell;
      if (total === 0n) continue;
      const buyShareBps = Number((buy * BPS) / total);
      if (buyShareBps < BUY_SHARE_MIN_BPS) continue;
      const cap = this.buyCap(mint);
      if (cap < MIN_CAP) continue;
      const stake = cap < STAKE ? cap : STAKE;
      const fee = this.feePerOrder();
      if (free < stake + fee) continue;
      orders.push({
        side: "buy",
        client_id: this.freshId(),
        mint,
        quote_lamports: stake.toString(),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      free -= stake + fee;
      room -= 1;
    }

    this.track(orders);
    return orders;
  }

  onDone(_done: Done): void {
    // Nothing to send after `done`; the harness flattens what is left.
  }
}

// --- wire: one JSON line in, one reply line out per batch ---

const bot = new PaperScalper();
let buffer = "";
let helloSeen = false;

function handleLine(line: string): void {
  if (line.trim() === "") return;
  const msg = JSON.parse(line) as Hello | Batch | Done;
  if (msg.type === "hello") {
    bot.onHello(msg as Hello);
    helloSeen = true;
  } else if (msg.type === "batch") {
    if (!helloSeen) throw new Error("batch before hello");
    const batch = msg as Batch;
    const orders = bot.onBatch(batch);
    process.stdout.write(JSON.stringify({ type: "reply", seq: batch.seq, orders }) + "\n");
  } else if (msg.type === "done") {
    bot.onDone(msg as Done);
    process.exit(0);
  } else {
    throw new Error(`unknown message type: ${(msg as { type: string }).type}`);
  }
}

process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let idx = buffer.indexOf("\n");
  while (idx >= 0) {
    const line = buffer.slice(0, idx);
    buffer = buffer.slice(idx + 1);
    handleLine(line);
    idx = buffer.indexOf("\n");
  }
});
process.stdin.on("end", () => {
  if (buffer.trim() !== "") handleLine(buffer);
});

