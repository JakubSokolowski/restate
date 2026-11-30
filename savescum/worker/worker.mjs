import * as http2 from "node:http2";
import * as restate from "@restatedev/restate-sdk";

let localNonce = 0;

function nextNonce(prefix) {
  localNonce += 1;
  return `${prefix}_${localNonce}_${Math.random().toString(16).slice(2, 10)}`;
}

const Ledger = restate.object({
  name: "Ledger",
  handlers: {
    append: async (ctx, req) => {
      const { id, tag, payload } = req;
      ctx.set(`entry:${id}`, { id, tag, len: payload.length, payload });
      const prevCount = (await ctx.get("count")) ?? 0;
      ctx.set("count", prevCount + 1);
      const nonce = await ctx.run("nonce", () => nextNonce("led"));
      return { id, tag, count: prevCount + 1, nonce };
    },
    get: async (ctx, req) => {
      const entry = await ctx.get(`entry:${req.id}`);
      return { found: entry !== null && entry !== undefined, entry: entry ?? null };
    },
    remove: async (ctx, req) => {
      ctx.clear(`entry:${req.id}`);
      return { cleared: true, id: req.id };
    },
    monoStep: async (ctx, req) => {
      const cur = (await ctx.get("ver")) ?? 0;
      if (cur !== req.expectedVer) {
        return { ok: false, ver: cur };
      }
      const next = cur + 1;
      ctx.set("ver", next);
      return { ok: true, ver: next };
    },
    getVer: async (ctx) => {
      const ver = (await ctx.get("ver")) ?? 0;
      return { ver };
    },
    lockClaim: async (ctx, req) => {
      const existing = await ctx.get("owner");
      if (existing) {
        return { won: false, owner: existing };
      }
      ctx.set("owner", req.owner);
      return { won: true, owner: req.owner };
    },
  },
});

const Bank = restate.object({
  name: "Bank",
  handlers: {
    init: async (ctx, req) => {
      const initialized = await ctx.get("initialized");
      if (!initialized) {
        for (let i = 1; i <= req.accounts; i++) {
          ctx.set(`bal:${i}`, req.initialBalance);
        }
        ctx.set("initialized", true);
      }
      return { ok: true };
    },
    transfer: async (ctx, req) => {
      const fromBal = (await ctx.get(`bal:${req.from}`)) ?? 0;
      const toBal = (await ctx.get(`bal:${req.to}`)) ?? 0;
      if (fromBal >= req.amount) {
        ctx.set(`bal:${req.from}`, fromBal - req.amount);
        ctx.set(`bal:${req.to}`, toBal + req.amount);
        return { moved: true, fromBal: fromBal - req.amount, toBal: toBal + req.amount };
      }
      return { moved: false, fromBal, toBal };
    },
    audit: async (ctx, req) => {
      let total = 0;
      let min = Infinity;
      let count = 0;
      for (let i = 1; i <= req.accounts; i++) {
        const bal = await ctx.get(`bal:${i}`);
        if (typeof bal === "number") {
          total += bal;
          if (bal < min) min = bal;
          count += 1;
        }
      }
      return { total, min, count };
    },
  },
});

const Receiver = restate.object({
  name: "Receiver",
  handlers: {
    credit: async (ctx, req) => {
      const prevHits = (await ctx.get(`tx:${req.txId}`)) ?? 0;
      const hits = prevHits + 1;
      ctx.set(`tx:${req.txId}`, hits);
      const total = ((await ctx.get("total")) ?? 0) + req.amount;
      ctx.set("total", total);
      return { txId: req.txId, hits, total };
    },
    inspectTx: async (ctx, req) => {
      const hits = (await ctx.get(`tx:${req.txId}`)) ?? 0;
      return { txId: req.txId, hits };
    },
  },
});

const Sender = restate.object({
  name: "Sender",
  handlers: {
    send: async (ctx, req) => {
      const prep = await ctx.run("prep", () => nextNonce("tx"));
      const res = await ctx
        .objectClient({ name: "Receiver" }, req.to)
        .credit({ txId: req.txId, amount: req.amount });
      ctx.set(`sent:${req.txId}`, { to: req.to, amount: req.amount, prep, hits: res.hits });
      return { ok: true, txId: req.txId, receiverHits: res.hits };
    },
    sendDelayed: async (ctx, req) => {
      const prep = await ctx.run("prep-delay", () => nextNonce("dtx"));
      ctx
        .objectSendClient({ name: "Receiver" }, req.to)
        .credit({ txId: req.txId, amount: req.amount }, restate.rpc.sendOpts({ delay: 25 }));
      ctx.set(`delayed:${req.txId}`, { to: req.to, amount: req.amount, prep });
      return { ok: true, txId: req.txId, prep };
    },
  },
});

const IdempotentOps = restate.service({
  name: "IdempotentOps",
  handlers: {
    compute: async (ctx, req) => {
      const n1 = await ctx.run("step-1", () => nextNonce("idem1"));
      await ctx.sleep(15);
      const n2 = await ctx.run("step-2", () => nextNonce("idem2"));
      return { token: req.token, execNonce: `${n1}|${n2}` };
    },
  },
});

const AwakeableGate = restate.object({
  name: "AwakeableGate",
  handlers: {
    awaitSignal: async (ctx, req) => {
      const { id, promise } = ctx.awakeable();
      ctx.set("pendingAwakeable", id);
      const preNonce = await ctx.run("pre-awk", () => nextNonce("awk"));
      const val = await promise;
      ctx.set("resolved", { preNonce, val, tag: req.tag });
      ctx.clear("pendingAwakeable");
      return { preNonce, val, tag: req.tag };
    },
    getPending: restate.handlers.object.shared(async (ctx) => {
      return {
        pendingAwakeable: (await ctx.get("pendingAwakeable")) ?? null,
        resolved: (await ctx.get("resolved")) ?? null,
      };
    }),
  },
});

const OrderWorkflow = restate.workflow({
  name: "OrderWorkflow",
  handlers: {
    run: async (ctx, req) => {
      const runNonce = await ctx.run("wf-nonce", () => nextNonce("wf"));
      ctx.set("tag", req.tag);
      ctx.set("runNonce", runNonce);
      await ctx.sleep(15);
      ctx.set("done", true);
      return { tag: req.tag, runNonce, done: true };
    },
    getStatus: async (ctx) => {
      return {
        tag: (await ctx.get("tag")) ?? null,
        runNonce: (await ctx.get("runNonce")) ?? null,
        done: Boolean(await ctx.get("done")),
      };
    },
  },
});

const handler = restate.createEndpointHandler({
  services: [Ledger, Bank, Receiver, Sender, IdempotentOps, OrderWorkflow, AwakeableGate],
});

const server = http2.createServer(handler);
server.on("error", (err) => {
  console.error("worker: fatal error", err);
  process.exit(1);
});
server.listen(9080, "0.0.0.0", () => {
  console.log("worker: Restate SDK HTTP/2 server listening on 0.0.0.0:9080");
});
