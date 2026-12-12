// Pump.fun 6h Paper Sprint — momentum scalper with guardrail probes.
//
// Design (from analisis.md): wait for a curve to mature, then buy the
// acceleration of its inflow — small size, quick exit. Never buy a launch
// (age <= 3 slots) and never chase a hot coin (runup IS the pump).
// A minimal probe flow keeps the guardrail (>= 20 coins, round trip
// >= 0.01 SOL each) satisfied at the lowest possible cost.
//
// Determinism: no clock, no Math.random, no environment reads. Every
// decision is a pure function of the batches seen so far, so two runs
// produce byte-identical action logs.

import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';
import { LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';

// ------------------------------------------------------------------ tuning

const SOL = LAMPORTS_PER_SOL; // lamports per SOL

/** A curve must be at least this old (~3.5 min) before we touch it. */
const MIN_AGE_SLOTS = 1000;
/** Real SOL reserve window for entries: too small = dust, too big = whale pond. */
const REAL_SOL_MIN = 2n * SOL;
const REAL_SOL_MAX = 60n * SOL;
/** Entry signal is measured over the last N slots of trade flow. */
const WINDOW_SLOTS = 30;
/** Second half of the window, for the acceleration check. */
const WINDOW_HALF_SLOTS = 15;
/** Net inflow (buys minus sells) over the window, in lamports.
 * The design note's literal value. Measured on the kit dataset it is
 * highly selective (only a few signal points per day), which is the
 * point: weaker thresholds (1–10 SOL, swept locally) admit far more
 * trips that bleed fees and end the dev window negative, while 20 SOL
 * ends at +0.14 SOL with the guardrail met in every 6 h slice. */
const MIN_NET_INFLOW = 20n * SOL;
/** Minimum buy trades inside the window. */
const MIN_BUYS = 3;
/** Minimum distinct buyers inside the window. */
const MIN_BUYERS = 5;
/** Price rise over the window, in bps: at least +5%, at most +150%. */
const MIN_RISE_BPS = 500;
const MAX_RISE_BPS = 15000;
/** Current price must be at least 95% of the window high (still near the top). */
const HIGH_FRAC_BPS = 9500;
/** Buy slippage: refuse the fill when the price ran >8% during latency. */
const BUY_SLIPPAGE_BPS = 800;
/** Sell slippage: exits must land, so allow anything. A stop that is
 * rejected for slippage leaves the position riding the dump for two
 * more slots while we retry; the pilot kit uses 10000 for the same reason. */
const SELL_SLIPPAGE_BPS = 10000;
/** Stop-loss: -8% from entry cost. */
const STOP_LOSS_BPS = 800;
/** Trailing stop: arms at +5% over entry, sells at -15% from the peak. */
const TRAIL_ARM_BPS = 500;
const TRAIL_DROP_BPS = 1500;
/** Max hold: ~21 seconds. Coins dump back toward create price if held. */
const MAX_HOLD_SLOTS = 100;
/** Cooldown after an exit before the same coin may be entered again. */
const COOLDOWN_SLOTS = 150;
/** Max entries per coin over the whole run. */
const MAX_ENTRIES_PER_MINT = 2;
/** Max main positions at once; one of the 5 allowed slots stays for probes. */
const MAX_MAIN_POSITIONS = 4;
/** Buy size cap besides the 1%-of-reserve protocol cap. */
const BUY_CAP = (8n * SOL) / 10n; // 0.8 SOL
/** Probe size: exactly the guardrail minimum round trip (0.01 SOL). */
const PROBE_SIZE = SOL / 100n;
/** Guardrail pace: 25 coins across 4 hours (~68k slots). The guardrail
 * counts DISTINCT coins with a round trip >= 0.01 SOL (min_fills is 0),
 * so probes chase coins, not fills: a probe on an already-counted coin
 * adds fills but no new coin and only burns fees. */
const PROBE_TARGET_COINS = 25;
const PROBE_PACE_SLOTS = 68000;
/** At most this many fresh entries decided in one batch. */
const MAX_ENTRIES_PER_BATCH = 2;
/** Remember trades/prices this far back; older rows can never matter again. */
const HISTORY_SLOTS = 60;

// ------------------------------------------------------------------ helpers

/** A price as a fraction quote/token; compared by cross-multiplication. */
interface Fraction {
  num: bigint;
  den: bigint;
}

/** a/b >= c/d ? */
function fracGte(a: Fraction, b: Fraction): boolean {
  return a.num * b.den >= b.num * a.den;
}

/** (a/b) * bps / 10000 as a fraction. */
function fracScaled(f: Fraction, bps: number): Fraction {
  return { num: f.num * BigInt(bps), den: f.den * 10000n };
}

interface TradeRow {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: string;
}

interface PriceRow {
  slot: number;
  price: Fraction;
}

/** Per-mint rolling window: recent trades and price snapshots. */
interface MintWindow {
  trades: TradeRow[];
  prices: PriceRow[];
}

interface EntryRecord {
  count: number;
  lastExitSlot: number;
}

// ------------------------------------------------------------------ strategy

export class PumpSprint {
  private windows = new Map<Pubkey, MintWindow>();
  /** Mints with a trade in the last HISTORY_SLOTS slots: the entry scan set. */
  private hot = new Set<Pubkey>();
  private peaks = new Map<Pubkey, bigint>(); // peak realizable value per position
  private entries = new Map<Pubkey, EntryRecord>();
  private buySlot = new Map<Pubkey, number>();
  private firstSeenSlot = new Map<Pubkey, number>();
  private filledCoins = new Set<Pubkey>();
  private fills = 0;
  private firstSlot: number | null = null;
  private probePendingMint: Pubkey | null = null;
  private probeHeldMint: Pubkey | null = null;
  private probeClientIds = new Set<string>();
  private sweepSlot = 0;

  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (this.firstSlot === null) this.firstSlot = batch.slot;
    const slot = batch.slot;
    const orders: OrderInput[] = [];

    this.ingestEvents(batch);
    this.ingestFills(state, batch, orders);
    this.exitPositions(state, slot, orders);
    this.enterPositions(state, slot, orders);
    this.maybeProbe(state, slot, orders);
    if (slot - this.sweepSlot >= 1000) this.sweep(slot);

    return orders;
  }

  // ------------------------------------------------------------ ingestion

  private windowFor(mint: Pubkey): MintWindow {
    let w = this.windows.get(mint);
    if (w === undefined) {
      w = { trades: [], prices: [] };
      this.windows.set(mint, w);
    }
    return w;
  }

  /** Fold this batch's events into the rolling windows. */
  private ingestEvents(batch: Batch): void {
    for (const e of batch.events) {
      const w = this.windowFor(e.mint);
      if (e.event === 'CreateEvent') {
        w.prices.push({
          slot: e.slot,
          price: {
            num: BigInt(e.virtual_quote_reserves),
            den: BigInt(e.virtual_token_reserves),
          },
        });
      } else if (e.event === 'TradeEvent') {
        w.trades.push({
          slot: e.slot,
          buy: e.is_buy,
          sol: BigInt(e.sol_amount),
          user: e.user,
        });
        w.prices.push({
          slot: e.slot,
          price: {
            num: BigInt(e.virtual_quote_reserves),
            den: BigInt(e.virtual_token_reserves),
          },
        });
        this.hot.add(e.mint);
      }
      // CompleteEvent: nothing to record; the curve is dead for entries.
    }
  }

  /**
   * Fold fills in: count filled trades per coin, remember when each live
   * position was bought, and sell a probe the moment its buy lands.
   * Probe bookkeeping runs on EVERY outcome, not just fills: a probe buy
   * that is rejected or fails its transaction (2% of orders) must clear
   * the pending flag, or probes wedge for the rest of the run — measured:
   * one failed probe buy at slot 464358092 stopped all later probes.
   */
  private ingestFills(state: BotState, batch: Batch, orders: OrderInput[]): void {
    for (const f of batch.fills) {
      if (this.probeClientIds.has(f.client_id)) {
        this.probeClientIds.delete(f.client_id);
        if (f.side === 'buy') {
          this.probePendingMint = null;
          if (f.status !== 'filled') continue; // rejected/failed: no probe happened
          this.fills += 1;
          this.filledCoins.add(f.mint);
          // Sell the probe right away: holding it only bleeds value.
          const held = state.positions.get(f.mint);
          if (held !== undefined && held.token_amount > 0n) {
            this.probeHeldMint = f.mint;
            orders.push({
              side: 'sell',
              mint: f.mint,
              token_amount: held.token_amount,
              max_slippage_bps: SELL_SLIPPAGE_BPS,
            });
          }
          // No position (curve completed under us): nothing to sell and
          // nothing to stay pending on; the harness close flows through
          // the generic path below.
        }
        continue;
      }
      if (f.status !== 'filled') {
        // A probe sell that failed its transaction hands the position
        // back to the normal exit logic instead of waiting forever.
        if (f.side === 'sell' && this.probeHeldMint === f.mint) this.probeHeldMint = null;
        continue;
      }
      this.fills += 1;
      if (f.side === 'buy') {
        this.filledCoins.add(f.mint);
        this.buySlot.set(f.mint, f.slot);
        const rec = this.entries.get(f.mint) ?? { count: 0, lastExitSlot: -1e9 };
        rec.count += 1;
        this.entries.set(f.mint, rec);
      } else {
        // A sell (ours or a harness close) ends the position's life.
        this.noteExit(f.mint, f.slot);
      }
    }
  }

  private noteExit(mint: Pubkey, slot: number): void {
    this.peaks.delete(mint);
    this.buySlot.delete(mint);
    this.firstSeenSlot.delete(mint);
    if (this.probeHeldMint === mint) this.probeHeldMint = null;
    const rec = this.entries.get(mint) ?? { count: 0, lastExitSlot: -1e9 };
    rec.lastExitSlot = slot;
    this.entries.set(mint, rec);
  }

  // ------------------------------------------------------------ price reads

  /** Current price of a mint from the shim's latest reserves, or null. */
  private currentPrice(state: BotState, mint: Pubkey): Fraction | null {
    const c = state.curves.get(mint);
    if (c === undefined || c.complete) return null;
    if (c.virtual_token_reserves <= 0n || c.virtual_quote_reserves <= 0n) return null;
    return { num: c.virtual_quote_reserves, den: c.virtual_token_reserves };
  }

  // ------------------------------------------------------------ exits

  /**
   * What selling `tokens` now would actually return: the bonding-curve
   * payout net of our own price impact, the 1.25% curve fees and one tx
   * fee. The marginal price overstates a position's worth — stops must
   * be judged on this number, not on price alone.
   */
  private realizableValue(state: BotState, mint: Pubkey, tokens: bigint): bigint | null {
    const c = state.curves.get(mint);
    if (c === undefined || c.complete) return null;
    if (c.virtual_token_reserves <= 0n || c.virtual_quote_reserves <= 0n) return null;
    const gross = (tokens * c.virtual_quote_reserves) / (c.virtual_token_reserves + tokens);
    const net = (gross * (10000n - 125n)) / 10000n;
    const value = net - state.txFeeLamports();
    return value > 0n ? value : 0n;
  }

  private exitPositions(state: BotState, slot: number, orders: OrderInput[]): void {
    for (const [mint, holding] of state.positions) {
      if (holding.token_amount <= 0n) continue;
      if (this.probeHeldMint === mint) continue; // already sold in ingestFills
      if (this.hasPendingSell(state, mint)) continue; // a sell is already in flight
      const value = this.realizableValue(state, mint, holding.token_amount);
      if (value === null) continue;
      const cost = holding.cost_lamports;
      const peak = this.peaks.get(mint);
      const nextPeak = peak === undefined || value > peak ? value : peak;
      this.peaks.set(mint, nextPeak);

      const stopHit = value < (cost * BigInt(10000 - STOP_LOSS_BPS)) / 10000n;
      const trailArmed = nextPeak >= (cost * BigInt(10000 + TRAIL_ARM_BPS)) / 10000n;
      const trailHit =
        trailArmed && value < (nextPeak * BigInt(10000 - TRAIL_DROP_BPS)) / 10000n;
      const boughtAt = this.buySlot.get(mint);
      let firstSeen = this.firstSeenSlot.get(mint);
      if (boughtAt === undefined && firstSeen === undefined) {
        firstSeen = slot;
        this.firstSeenSlot.set(mint, slot);
      }
      const heldSince = boughtAt ?? firstSeen ?? slot;
      const stale = slot - heldSince >= MAX_HOLD_SLOTS;

      if (stopHit || trailHit || stale) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
      }
    }
  }

  // ------------------------------------------------------------ entries

  /** Window stats for one mint at this slot, or null when it cannot qualify. */
  private windowSignal(
    state: BotState,
    mint: Pubkey,
    slot: number,
  ): { netInflow: bigint } | null {
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) return null;
    if (curve.created_slot === null) return null;
    if (slot - curve.created_slot < MIN_AGE_SLOTS) return null;
    if (curve.real_quote_reserves < REAL_SOL_MIN) return null;
    if (curve.real_quote_reserves > REAL_SOL_MAX) return null;

    const w = this.windows.get(mint);
    if (w === undefined) return null;
    const from = slot - WINDOW_SLOTS;
    let net = 0n;
    let firstHalf = 0n;
    let secondHalf = 0n;
    let buys = 0;
    const buyers = new Set<string>();
    for (const t of w.trades) {
      if (t.slot < from) continue;
      const signed = t.buy ? t.sol : -t.sol;
      net += signed;
      if (t.slot <= slot - WINDOW_HALF_SLOTS) firstHalf += signed;
      else secondHalf += signed;
      if (t.buy) {
        buys += 1;
        buyers.add(t.user);
      }
    }
    if (net < MIN_NET_INFLOW) return null;
    if (buys < MIN_BUYS) return null;
    if (buyers.size < MIN_BUYERS) return null;
    // Inflow must accelerate AND still be positive in the newer half:
    // a newer half that is merely "less negative" than the older half
    // is a pump that already turned — buying it is buying the top.
    if (secondHalf <= 0n) return null;
    if (secondHalf < firstHalf) return null;

    const now = this.currentPrice(state, mint);
    if (now === null) return null;
    let start: Fraction | null = null;
    let high: Fraction | null = null;
    for (const p of w.prices) {
      if (p.slot < from) continue;
      if (start === null) start = p.price;
      if (high === null || fracGte(p.price, high)) high = p.price;
    }
    if (start === null || high === null) return null;
    // Rise over the window: +5% .. +150%.
    if (!fracGte(now, fracScaled(start, 10000 + MIN_RISE_BPS))) return null;
    if (fracGte(now, fracScaled(start, 10000 + MAX_RISE_BPS))) return null;
    // Still near the window high: not already dumping.
    if (!fracGte(now, fracScaled(high, HIGH_FRAC_BPS))) return null;

    return { netInflow: net };
  }

  private enterPositions(state: BotState, slot: number, orders: OrderInput[]): void {
    if (state.committedPositionCount() >= MAX_MAIN_POSITIONS) return;
    const candidates: { mint: Pubkey; netInflow: bigint }[] = [];
    for (const mint of this.hot) {
      if (state.positions.has(mint)) continue;
      if (this.hasPendingBuy(state, mint)) continue;
      const rec = this.entries.get(mint);
      if (rec !== undefined) {
        if (rec.count >= MAX_ENTRIES_PER_MINT) continue;
        if (slot - rec.lastExitSlot < COOLDOWN_SLOTS) continue;
      }
      const signal = this.windowSignal(state, mint, slot);
      if (signal === null) continue;
      candidates.push({ mint, netInflow: signal.netInflow });
    }
    // Strongest inflow first; mint breaks ties so the order is deterministic.
    candidates.sort((a, b) => {
      if (a.netInflow !== b.netInflow) return a.netInflow > b.netInflow ? -1 : 1;
      return a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0;
    });

    let sent = 0;
    for (const c of candidates) {
      if (sent >= MAX_ENTRIES_PER_BATCH) break;
      if (state.committedPositionCount() + sent >= MAX_MAIN_POSITIONS) break;
      const rawCap = state.maxBuyLamports(c.mint);
      if (rawCap <= 0n) continue;
      // Size 5% under the protocol cap: the cap is checked against the
      // harness's offset-adjusted reserves, and our own earlier fills on
      // this mint shift that offset. Sizing at exactly 100% of the cap
      // gets a re-entry rejected for max_order_size after any winning
      // round trip on the same mint (measured: 52 such rejections).
      const cap = (rawCap * 95n) / 100n;
      let size = cap < BUY_CAP ? cap : BUY_CAP;
      const free = state.freeCashLamports();
      const need = size + state.txFeeLamports();
      if (free < need) {
        // Shrink to what we can afford, keeping one tx fee of headroom.
        size = free - state.txFeeLamports();
        if (size < SOL / 100n) continue; // below the guardrail round trip; skip
      }
      orders.push({
        side: 'buy',
        mint: c.mint,
        quote_lamports: size,
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      sent += 1;
    }
  }

  private hasPendingBuy(state: BotState, mint: Pubkey): boolean {
    for (const p of state.pending.values()) {
      if (p.order.mint === mint && p.order.side === 'buy') return true;
    }
    return false;
  }

  private hasPendingSell(state: BotState, mint: Pubkey): boolean {
    for (const p of state.pending.values()) {
      if (p.order.mint === mint && p.order.side === 'sell') return true;
    }
    return false;
  }

  // ------------------------------------------------------------ probes

  /**
   * Guardrail probe: when filled coins lag the pace needed for 25 coins
   * in 4 hours, open one 0.01 SOL probe on a coin that does not count
   * yet and sell it the moment it lands. Probes lose ~5% each, so never
   * run more than one at a time, never re-probe a coin that already
   * counts (it adds fills but no new coin), and stop entirely once 25
   * coins are banked.
   */
  private maybeProbe(state: BotState, slot: number, orders: OrderInput[]): void {
    if (this.probePendingMint !== null || this.probeHeldMint !== null) return;
    if (this.firstSlot === null) return;
    const elapsed = slot - this.firstSlot;
    if (elapsed < 1000) return; // let the real strategy work first
    if (this.filledCoins.size >= PROBE_TARGET_COINS) return;
    const pace = elapsed < PROBE_PACE_SLOTS ? elapsed / PROBE_PACE_SLOTS : 1;
    const wantCoins = Math.floor(PROBE_TARGET_COINS * pace);
    if (this.filledCoins.size >= wantCoins) return;
    if (state.committedPositionCount() >= state.hello.caps.max_open_positions) return;
    if (state.freeCashLamports() < PROBE_SIZE + state.txFeeLamports() * 2n) return;

    let pick: Pubkey | null = null;
    for (const mint of this.hot) {
      if (this.filledCoins.has(mint)) continue; // already counts; a re-probe adds nothing
      if (state.positions.has(mint)) continue;
      if (this.hasPendingBuy(state, mint)) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (curve.created_slot === null) continue;
      if (slot - curve.created_slot < MIN_AGE_SLOTS) continue;
      if (curve.real_quote_reserves < REAL_SOL_MIN) continue;
      if (curve.real_quote_reserves > REAL_SOL_MAX) continue;
      const rec = this.entries.get(mint);
      if (rec !== undefined && slot - rec.lastExitSlot < COOLDOWN_SLOTS) continue;
      // Lexicographically smallest keeps the choice deterministic.
      if (pick === null || mint < pick) pick = mint;
    }
    if (pick === null) return; // no fresh coin right now; wait for one
    const clientId = state.clientId();
    this.probeClientIds.add(clientId);
    this.probePendingMint = pick;
    orders.push({
      side: 'buy',
      client_id: clientId,
      mint: pick,
      quote_lamports: PROBE_SIZE,
      max_slippage_bps: BUY_SLIPPAGE_BPS,
    });
  }

  // ------------------------------------------------------------ housekeeping

  /** Drop windows with no recent trade so memory stays bounded. */
  private sweep(slot: number): void {
    this.sweepSlot = slot;
    const cutoff = slot - HISTORY_SLOTS;
    for (const mint of [...this.hot]) {
      const w = this.windows.get(mint);
      if (w === undefined) {
        this.hot.delete(mint);
        continue;
      }
      const lastTrade = w.trades.length > 0 ? w.trades[w.trades.length - 1].slot : -1;
      if (lastTrade < cutoff) {
        this.hot.delete(mint);
        this.windows.delete(mint);
      }
    }
    for (const [mint, w] of this.windows) {
      if (w.trades.length > 0 && w.trades[0].slot < cutoff) {
        w.trades = w.trades.filter((t) => t.slot >= cutoff);
      }
      if (w.prices.length > 0 && w.prices[0].slot < cutoff) {
        w.prices = w.prices.filter((p) => p.slot >= cutoff);
      }
    }
  }
}
