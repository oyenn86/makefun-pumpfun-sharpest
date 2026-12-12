// Pump.fun 6h Paper Sprint: Sharpest Trading Bot Wins.
// Entry point: wires the PumpSprint strategy to the replay harness shim.
// The shim owns stdin/stdout; diagnostics go to stderr only.

import { runBot } from './vendor/makefun-bot.ts';
import { PumpSprint } from './strategy.ts';

const strategy = new PumpSprint();

await runBot({
  onBatch(state, batch) {
    return strategy.onBatch(state, batch);
  },

  onDone(state, done) {
    const cash = state.cash;
    const start = BigInt(state.hello.capital.lamports);
    const pnl = cash - start;
    console.error(
      `[done] reason=${done.reason} batches=${state.seq + 1} ` +
        `cash=${cash} pnl_lamports=${pnl} ` +
        `open_positions=${state.positions.size} pending=${state.pending.size}`,
    );
  },
});
