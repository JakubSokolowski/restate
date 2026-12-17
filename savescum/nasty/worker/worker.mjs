import * as http2 from "node:http2";
import * as restate from "@restatedev/restate-sdk";

let localNonce = 0;

function nextNonce(prefix) {
  localNonce += 1;
  return `${prefix}_${localNonce}_${Math.random().toString(16).slice(2, 10)}`;
}

// 1. StateBox: ctx.clearAll() + multi-key batch writes + concurrent shared reads
async function inspectBox(ctx) {
  const keys = await ctx.stateKeys();
  if (keys.length === 0) {
    return { empty: true, epoch: 0, count: 0, intact: true, badKeys: [] };
  }
  const epoch = await ctx.get("epoch");
  const count = await ctx.get("count");
  const nonce = await ctx.get("nonce");
  const badKeys = [];
  const dataKeys = keys.filter((k) => k.startsWith("k_"));
  if (typeof epoch !== "number" || typeof count !== "number" || typeof nonce !== "string") {
    badKeys.push(`meta:${String(epoch)}:${String(count)}:${String(nonce)}`);
  } else {
    if (dataKeys.length !== count) {
      badKeys.push(`len:${dataKeys.length}!=${count}`);
    }
    for (const k of dataKeys) {
      const idx = k.slice(2);
      const val = await ctx.get(k);
      const exp = `${epoch}:${idx}:${nonce}`;
      if (val !== exp) {
        badKeys.push(`${k}=${String(val)}!=${exp}`);
      }
    }
    const batch = await ctx.get("batch");
    if (!batch || batch.epoch !== epoch || batch.count !== count || batch.nonce !== nonce) {
      badKeys.push(`batch:${JSON.stringify(batch)}`);
    }
  }
  return {
    empty: false,
    epoch: typeof epoch === "number" ? epoch : -1,
    count: typeof count === "number" ? count : -1,
    intact: badKeys.length === 0,
    badKeys,
  };
}

const StateBox = restate.object({
  name: "StateBox",
  handlers: {
    writeBatch: async (ctx, req) => {
      const { epoch, keyCount } = req;
      const curEpoch = (await ctx.get("epoch")) ?? 0;
      if (epoch <= curEpoch) {
        return { applied: false, curEpoch };
      }
      const nonce = await ctx.run("batch-nonce", () => nextNonce("sb"));
      ctx.clearAll();
      ctx.set("epoch", epoch);
      ctx.set("count", keyCount);
      ctx.set("nonce", nonce);
      for (let i = 0; i < keyCount; i++) {
        ctx.set(`k_${i}`, `${epoch}:${i}:${nonce}`);
      }
      ctx.set("batch", { epoch, count: keyCount, nonce });
      return { applied: true, epoch, keyCount, nonce };
    },
    // Exclusive: holds the object's lock for the whole invocation, retries included, so no
    // writeBatch can commit between its reads. This is where the multi-key check belongs.
    verify: async (ctx) => inspectBox(ctx),
    // Shared: runs concurrently with writeBatch. Restate journals each read, and a retried
    // attempt replays earlier reads but takes later ones from a newer state snapshot, so
    // several reads here are not one snapshot. Read the single batch value only.
    verifyShared: restate.handlers.object.shared(async (ctx) => {
      const batch = await ctx.get("batch");
      if (batch === null || batch === undefined) {
        return { empty: true, epoch: 0, count: 0, intact: true, badKeys: [] };
      }
      const intact =
        typeof batch.epoch === "number" &&
        typeof batch.count === "number" &&
        typeof batch.nonce === "string";
      return {
        empty: false,
        epoch: intact ? batch.epoch : -1,
        count: intact ? batch.count : -1,
        intact,
        badKeys: intact ? [] : [`batch:${JSON.stringify(batch)}`],
      };
    }),
  },
});

// 2. Escrow + SagaVault: mid-flight cancellation, pause/resume, kill & saga compensation
const Escrow = restate.object({
  name: "Escrow",
  handlers: {
    reserve: async (ctx, req) => {
      const { txId, amount } = req;
      const existing = await ctx.get(`tx:${txId}`);
      if (existing) {
        return { dup: true, state: existing };
      }
      ctx.set(`tx:${txId}`, { status: "pending", amount });
      const reserved = ((await ctx.get("reserved")) ?? 0) + amount;
      const pending = ((await ctx.get("pending")) ?? 0) + amount;
      ctx.set("reserved", reserved);
      ctx.set("pending", pending);
      return { dup: false, reserved, pending };
    },
    confirm: async (ctx, req) => {
      const { txId } = req;
      const rec = await ctx.get(`tx:${txId}`);
      if (!rec) {
        return { ok: false, reason: "missing" };
      }
      if (rec.status === "confirmed") {
        const dc = ((await ctx.get("doubleConfirm")) ?? 0) + 1;
        ctx.set("doubleConfirm", dc);
        return { ok: false, reason: "doubleConfirm" };
      }
      if (rec.status === "released") {
        const cf = ((await ctx.get("conflict")) ?? 0) + 1;
        ctx.set("conflict", cf);
        return { ok: false, reason: "conflict" };
      }
      ctx.set(`tx:${txId}`, { status: "confirmed", amount: rec.amount });
      const pending = ((await ctx.get("pending")) ?? 0) - rec.amount;
      const confirmed = ((await ctx.get("confirmed")) ?? 0) + rec.amount;
      ctx.set("pending", pending);
      ctx.set("confirmed", confirmed);
      return { ok: true, confirmed, pending };
    },
    release: async (ctx, req) => {
      const { txId } = req;
      const rec = await ctx.get(`tx:${txId}`);
      if (!rec) {
        return { ok: false, reason: "missing" };
      }
      if (rec.status === "released") {
        const dr = ((await ctx.get("doubleRelease")) ?? 0) + 1;
        ctx.set("doubleRelease", dr);
        return { ok: false, reason: "doubleRelease" };
      }
      if (rec.status === "confirmed") {
        // A cancel can reach the saga after Escrow.confirm already committed but before the
        // saga saw its reply; the saga then compensates a step that cannot be undone.
        const late = ((await ctx.get("lateRelease")) ?? 0) + 1;
        ctx.set("lateRelease", late);
        return { ok: false, reason: "alreadyConfirmed" };
      }
      ctx.set(`tx:${txId}`, { status: "released", amount: rec.amount });
      const pending = ((await ctx.get("pending")) ?? 0) - rec.amount;
      const released = ((await ctx.get("released")) ?? 0) + rec.amount;
      ctx.set("pending", pending);
      ctx.set("released", released);
      return { ok: true, released, pending };
    },
    // Exclusive: holds the object's lock across retries so no reserve/confirm/release can
    // commit between these reads; a shared handler replays earlier journaled reads and takes
    // later ones from a newer snapshot.
    audit: async (ctx) => {
      return {
        reserved: (await ctx.get("reserved")) ?? 0,
        confirmed: (await ctx.get("confirmed")) ?? 0,
        released: (await ctx.get("released")) ?? 0,
        pending: (await ctx.get("pending")) ?? 0,
        doubleConfirm: (await ctx.get("doubleConfirm")) ?? 0,
        doubleRelease: (await ctx.get("doubleRelease")) ?? 0,
        conflict: (await ctx.get("conflict")) ?? 0,
        lateRelease: (await ctx.get("lateRelease")) ?? 0,
      };
    },
  },
});

const SagaVault = restate.object({
  name: "SagaVault",
  handlers: {
    execute: async (ctx, req) => {
      const { txId, escrowId, amount, sleepMs } = req;
      const prep = await ctx.run("saga-prep", () => nextNonce("sg"));
      let reserved = false;
      try {
        await ctx.objectClient({ name: "Escrow" }, escrowId).reserve({ txId, amount });
        reserved = true;
        await ctx.sleep(sleepMs);
        const conf = await ctx.objectClient({ name: "Escrow" }, escrowId).confirm({ txId });
        ctx.set("lastTx", { txId, status: "confirmed", prep, confOk: conf.ok });
        return { status: "confirmed", txId, prep, confOk: conf.ok };
      } catch (err) {
        if (err instanceof restate.TerminalError) {
          if (reserved) {
            await ctx.objectClient({ name: "Escrow" }, escrowId).release({ txId });
          }
          ctx.set("lastTx", { txId, status: "compensated", prep });
          throw err;
        }
        throw err;
      }
    },
    ping: async (ctx) => {
      return { pong: true, lastTx: (await ctx.get("lastTx")) ?? null };
    },
  },
});

// 3. RaceWorkflow: RestatePromise.race([ctx.promise("approval"), ctx.sleep(25)]) + durable promise
const RaceWorkflow = restate.workflow({
  name: "RaceWorkflow",
  handlers: {
    run: async (ctx, req) => {
      const startNonce = await ctx.run("wf-start", () => nextNonce("rwf"));
      const approvalP = ctx
        .promise("approval")
        .get()
        .map((v) => ({ kind: "approved", val: v }));
      const timerP = ctx.sleep(25).map(() => ({ kind: "timeout", val: null }));
      const winner = await restate.RestatePromise.race([approvalP, timerP]);
      const postNonce = await ctx.run("wf-post", () => nextNonce("rpost"));
      const result = { tag: req.tag, startNonce, winner, postNonce };
      ctx.set("outcome", result);
      await ctx.promise("done").resolve(result);
      return result;
    },
    approve: async (ctx, req) => {
      await ctx.promise("approval").resolve(req.decision);
      return { ok: true, decision: req.decision };
    },
    inspect: async (ctx) => {
      return {
        outcome: (await ctx.get("outcome")) ?? null,
        done: (await ctx.promise("done").peek()) ?? null,
      };
    },
  },
});

// 4. Shard + ScatterGather: RestatePromise.all fan-out/fan-in across 4 Virtual Objects
const Shard = restate.object({
  name: "Shard",
  handlers: {
    apply: async (ctx, req) => {
      const prevHits = (await ctx.get(`tx:${req.batchId}`)) ?? 0;
      const hits = prevHits + 1;
      ctx.set(`tx:${req.batchId}`, hits);
      const shardNonce = await ctx.run("shard-nonce", () => nextNonce("sh"));
      ctx.set(`nonce:${req.batchId}`, shardNonce);
      return { shard: ctx.key, hits, shardNonce };
    },
    inspectTx: restate.handlers.object.shared(async (ctx, req) => {
      return {
        shard: ctx.key,
        hits: (await ctx.get(`tx:${req.batchId}`)) ?? 0,
        shardNonce: (await ctx.get(`nonce:${req.batchId}`)) ?? null,
      };
    }),
  },
});

const ScatterGather = restate.service({
  name: "ScatterGather",
  handlers: {
    fanout: async (ctx, req) => {
      const batchNonce = await ctx.run("batch-nonce", () => nextNonce("sgb"));
      const calls = [0, 1, 2, 3].map((i) =>
        ctx.objectClient({ name: "Shard" }, `shard_${i}`).apply({
          batchId: req.batchId,
          amount: req.amount,
        })
      );
      const results = await restate.RestatePromise.all(calls);
      await ctx.sleep(10);
      const finishNonce = await ctx.run("finish-nonce", () => nextNonce("sgf"));
      return { batchId: req.batchId, batchNonce, finishNonce, results };
    },
  },
});

const handler = restate.createEndpointHandler({
  services: [StateBox, Escrow, SagaVault, RaceWorkflow, Shard, ScatterGather],
});

const server = http2.createServer(handler);
server.on("error", (err) => {
  console.error("nasty-worker: fatal error", err);
  process.exit(1);
});
server.listen(9080, "0.0.0.0", () => {
  console.log("nasty-worker: Restate SDK HTTP/2 server listening on 0.0.0.0:9080");
});
