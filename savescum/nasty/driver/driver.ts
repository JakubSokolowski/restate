import * as net from "node:net";
import * as sdk from "@jakubsokolowski/savescum";

const INGRESS_NODES = (
  process.env.RESTATE_INGRESS_NODES ??
  "http://restate1:8080,http://restate2:8080,http://restate3:8080"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const ADMIN_NODES = (
  process.env.RESTATE_ADMIN_NODES ??
  "http://restate1:9070,http://restate2:9070,http://restate3:9070"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const WORKER_URI = process.env.WORKER_URI ?? "http://worker:9080";
const WORKER_COUNT = 3;

interface ApiResp {
  ok: boolean;
  status: number;
  json: unknown;
}

async function req(
  url: string,
  method: string,
  body?: unknown,
  extraHeaders?: Record<string, string>,
  timeoutMs = 2000
): Promise<ApiResp> {
  try {
    // Always disable HTTP/1.1 keep-alive pooling so Bun fetch never silently retries a POST on socket reset
    const headers: Record<string, string> = { connection: "close", ...(extraHeaders ?? {}) };
    if (body !== undefined) {
      headers["content-type"] = "application/json";
    }
    const res = await fetch(url, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    if (res.status === 200 || res.status === 201 || res.status === 202) {
      if (text.length === 0) {
        return res.status === 202
          ? { ok: true, status: 202, json: null }
          : { ok: false, status: 0, json: null };
      }
      try {
        return { ok: true, status: res.status, json: JSON.parse(text) };
      } catch {
        return { ok: false, status: 0, json: null };
      }
    }
    let json: unknown = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text);
      } catch {
        json = text;
      }
    }
    return { ok: true, status: res.status, json };
  } catch {
    return { ok: false, status: 0, json: null };
  }
}

function tcpProbe(host: string, port: number, timeoutMs = 300): Promise<boolean> {
  return new Promise((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try {
        sock.destroy();
      } catch {
        // ignore
      }
      resolve(ok);
    };
    const sock = net.createConnection({ host, port });
    const timer = setTimeout(() => finish(false), timeoutMs);
    sock.once("connect", () => finish(true));
    sock.once("error", () => finish(false));
  });
}

async function waitForPorts(): Promise<void> {
  const targets: Array<[string, number]> = INGRESS_NODES.map((u) => [new URL(u).hostname, 5122]);
  const workerUrl = new URL(WORKER_URI);
  targets.push([workerUrl.hostname, Number(workerUrl.port || "9080")]);
  console.log(`nasty-driver: waiting for ${targets.map(([h, p]) => `${h}:${p}`).join(", ")}`);
  let lastChecks: boolean[] = targets.map(() => false);
  for (let attempt = 1; attempt <= 200; attempt++) {
    lastChecks = await Promise.all(targets.map(([h, p]) => tcpProbe(h, p, 300)));
    if (lastChecks.every(Boolean)) {
      console.log(`nasty-driver: all ${targets.length} endpoints listening attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  const summary = targets.map(([h, p], i) => `${h}:${p}=${lastChecks[i] ? "up" : "down"}`).join(",");
  throw new Error(`ports_timeout:${summary}`);
}

async function waitForAdminHealth(): Promise<void> {
  let lastStatuses: string[] = [];
  for (let attempt = 1; attempt <= 120; attempt++) {
    let okCount = 0;
    lastStatuses = [];
    for (const admin of ADMIN_NODES) {
      try {
        const res = await fetch(`${admin}/health`, {
          headers: { connection: "close" },
          signal: AbortSignal.timeout(400),
        });
        lastStatuses.push(`${admin}=${res.status}`);
        if (res.status === 200) okCount += 1;
      } catch (e) {
        lastStatuses.push(`${admin}=err:${String(e).slice(0, 30)}`);
      }
    }
    if (okCount === ADMIN_NODES.length) {
      console.log(`nasty-driver: all ${okCount} Restate admin endpoints healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error(`admin_health_timeout:${lastStatuses.join(",")}`);
}

async function registerWorker(): Promise<void> {
  let lastInfo = "";
  for (let attempt = 1; attempt <= 40; attempt++) {
    const admin = ADMIN_NODES[attempt % ADMIN_NODES.length];
    const r = await req(`${admin}/deployments`, "POST", { uri: WORKER_URI, force: true }, undefined, 2500);
    lastInfo = `status=${r.status}_body=${JSON.stringify(r.json).slice(0, 80)}`;
    if (r.ok && (r.status === 200 || r.status === 201 || r.status === 409)) {
      console.log(`nasty-driver: worker deployment registered status=${r.status} attempt=${attempt}`);
      return;
    }
    await Bun.sleep(150);
  }
  throw new Error(`register_worker_failed:${lastInfo}`);
}

try {
  await waitForPorts();
  await waitForAdminHealth();
  await registerWorker();
} catch (err) {
  const msg = err instanceof Error ? err.message : String(err);
  console.error(`nasty-driver: boot failed: ${msg}`);
  sdk.setupComplete();
  await sdk.flush();
  await Bun.sleep(100);
  sdk.always("restate_nasty_boot_succeeded", false, msg);
  await sdk.flush();
  while (true) {
    await Bun.sleep(1000);
  }
}

const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`nasty-driver: setup_complete sent, launching adversarial Restate ${prepared.engine} workflow`);

function pickIngress(): string {
  return sdk.randomChoice(INGRESS_NODES);
}

function pickAdmin(): string {
  return sdk.randomChoice(ADMIN_NODES);
}

// 1. StateBox tracking (ctx.clearAll() atomicity + no rollback)
const boxNextEpoch = new Map<string, number>([
  ["box_1", 1],
  ["box_2", 1],
]);
const boxAckedEpoch = new Map<string, number>([
  ["box_1", 0],
  ["box_2", 0],
]);

// 2. SagaVault / Escrow tracking (cancel, kill, pause+resume)
let nextSagaSeq = 1;
const recentVaultKeys: string[] = [];

// 3. RaceWorkflow tracking (RestatePromise.race + durable promise)
interface RaceRecord {
  tag: string;
  startNonce: string;
  postNonce: string;
  winnerKind: string;
  winnerVal: string | null;
}
const ackedRaces = new Map<string, RaceRecord>();
let nextRaceSeq = 1;

// 4. ScatterGather fanout tracking (RestatePromise.all + Idempotency-Key)
interface FanoutRecord {
  amount: number;
  batchNonce: string;
  finishNonce: string;
  shards: Record<string, string>;
}
const ackedFanouts = new Map<string, FanoutRecord>();
let nextFanoutSeq = 1;

// Op 1: StateBox writeBatch + concurrent shared verifyShared (clearAll atomicity)
async function opStateBox(): Promise<void> {
  const key = sdk.randomInt(2) === 0 ? "box_1" : "box_2";
  const epoch = boxNextEpoch.get(key)!;
  boxNextEpoch.set(key, epoch + 1);
  const keyCount = 2 + sdk.randomInt(5);
  const n1 = pickIngress();
  const n2 = pickIngress();

  // Fire exclusive clearAll+set concurrently with a shared read!
  const [w, s] = await Promise.all([
    req(`${n1}/StateBox/${key}/writeBatch`, "POST", { epoch, keyCount }, undefined, 1800),
    req(`${n2}/StateBox/${key}/verifyShared`, "POST", {}, undefined, 1800),
  ]);

  if (w.ok && w.status === 200 && w.json) {
    const res = w.json as { applied?: boolean; epoch?: number };
    if (res.applied && typeof res.epoch === "number") {
      const prev = boxAckedEpoch.get(key) ?? 0;
      if (res.epoch > prev) {
        boxAckedEpoch.set(key, res.epoch);
      }
      sdk.reachable("statebox_batch_acked");
      sdk.explore("statebox_epoch", `${key}:${Math.min(25, res.epoch)}`);
    }
  }

  if (s.ok && s.status === 200 && s.json) {
    const res = s.json as { empty?: boolean; epoch?: number; intact?: boolean; badKeys?: string[] };
    const intact = res.intact === true;
    sdk.always(
      "restate_clearall_atomic_snapshot",
      intact,
      `key=${key}_epoch=${res.epoch}_bad=${(res.badKeys ?? []).join(";").slice(0, 80)}_node=${n2}`
    );
    if (!intact) {
      console.error(`DEFECT restate_clearall_atomic_snapshot key=${key} res=${JSON.stringify(res)} node=${n2}`);
      await sdk.flush();
    } else if (!res.empty) {
      sdk.reachable("statebox_shared_intact");
    }
  }

  // Subsequent read after writeBatch completes must never roll back below ackedEpoch
  const acked = boxAckedEpoch.get(key) ?? 0;
  if (acked > 0) {
    const n3 = pickIngress();
    const v = await req(`${n3}/StateBox/${key}/verify`, "POST", {}, undefined, 1800);
    if (v.ok && v.status === 200 && v.json) {
      const res = v.json as { empty?: boolean; epoch?: number; intact?: boolean; badKeys?: string[] };
      const intact = res.intact === true;
      sdk.always(
        "restate_clearall_atomic_snapshot",
        intact,
        `post_key=${key}_epoch=${res.epoch}_bad=${(res.badKeys ?? []).join(";").slice(0, 80)}`
      );
      if (!intact) {
        console.error(`DEFECT restate_clearall_atomic_snapshot post key=${key} res=${JSON.stringify(res)}`);
        await sdk.flush();
      }
      const noRollback = typeof res.epoch === "number" && res.epoch >= acked;
      sdk.always(
        "restate_statebox_no_rollback",
        noRollback,
        `key=${key}_got=${res.epoch}_acked=${acked}_node=${n3}`
      );
      if (!noRollback) {
        console.error(`DEFECT restate_statebox_no_rollback key=${key} got=${res.epoch} < acked=${acked}`);
        await sdk.flush();
      }
    }
  }
}

// Op 2: SagaVault + Admin cancel / pause+resume / kill
async function opSagaAdversary(workerId: number): Promise<void> {
  const seq = nextSagaSeq++;
  const txId = `stx_${seq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const vaultKey = `vault_${(seq % 4) + 1}`;
  const escrowId = `escrow_${(seq % 2) + 1}`;
  const amount = sdk.randomInt(25) + 1;
  const sleepMs = 25 + sdk.randomInt(35);

  const start = await req(
    `${pickIngress()}/SagaVault/${vaultKey}/execute/send`,
    "POST",
    { txId, escrowId, amount, sleepMs },
    { "idempotency-key": `sik_${txId}` },
    1800
  );
  if (!start.ok || (start.status !== 200 && start.status !== 202) || !start.json) return;
  const invId = (start.json as { invocationId?: string }).invocationId;
  if (!invId) return;

  recentVaultKeys.push(vaultKey);
  if (recentVaultKeys.length > 8) recentVaultKeys.shift();

  const modeRoll = sdk.randomInt(100);
  await Bun.sleep(10 + sdk.randomInt(20));

  if (modeRoll < 35) {
    // Cancel mid-flight -> should trigger compensation (Escrow/release) and unlock VO queue
    const c = await req(`${pickAdmin()}/invocations/${invId}/cancel`, "PATCH", undefined, undefined, 1500);
    if (c.ok && c.status >= 200 && c.status < 300) {
      sdk.reachable("saga_admin_cancel_acked");
    }
  } else if (modeRoll < 65) {
    // Pause then Resume mid-flight
    const p = await req(`${pickAdmin()}/invocations/${invId}/pause`, "PATCH", undefined, undefined, 1500);
    if (p.ok && p.status >= 200 && p.status < 300) {
      sdk.reachable("saga_admin_pause_acked");
      await Bun.sleep(15);
      const r = await req(
        `${pickAdmin()}/invocations/${invId}/resume?deployment=keep`,
        "PATCH",
        undefined,
        undefined,
        1500
      );
      if (r.ok && r.status >= 200 && r.status < 300) {
        sdk.reachable("saga_admin_resume_acked");
      }
    }
  } else if (modeRoll < 80) {
    // Hard kill mid-flight -> stops without compensation, must unlock VO queue cleanly
    const k = await req(`${pickAdmin()}/invocations/${invId}/kill`, "PATCH", undefined, undefined, 1500);
    if (k.ok && k.status >= 200 && k.status < 300) {
      sdk.reachable("saga_admin_kill_acked");
    }
  } else {
    // Let it complete naturally and attach
    const att = await req(`${pickIngress()}/restate/invocation/${invId}/attach`, "GET", undefined, undefined, 2200);
    if (att.ok && att.status === 200 && att.json) {
      const res = att.json as { status?: string; confOk?: boolean };
      if (res.status === "confirmed") {
        sdk.reachable("saga_normal_confirmed");
      }
    }
  }

  // Ping the Virtual Object to verify queue stays responsive after cancel/kill/pause+resume
  const ping = await req(`${pickIngress()}/SagaVault/${vaultKey}/ping`, "POST", {}, undefined, 1800);
  if (ping.ok && ping.status === 200 && ping.json && (ping.json as { pong?: boolean }).pong) {
    sdk.reachable("saga_vault_ping_ok");
  }
}

// Op 3: RaceWorkflow (RestatePromise.race([ctx.promise("approval"), ctx.sleep(25)]))
async function opRaceWorkflow(): Promise<void> {
  const shouldVerify = ackedRaces.size > 0 && sdk.randomInt(2) === 0;
  if (shouldVerify) {
    const ids = Array.from(ackedRaces.keys());
    const wfId = ids[sdk.randomInt(ids.length)];
    const exp = ackedRaces.get(wfId)!;

    // Adversarially attempt to overwrite the already-resolved approval promise
    await req(
      `${pickIngress()}/RaceWorkflow/${wfId}/approve`,
      "POST",
      { decision: "evil_overwrite" },
      undefined,
      1200
    );

    const node = pickIngress();
    const ins = await req(`${node}/RaceWorkflow/${wfId}/inspect`, "POST", {}, undefined, 1800);
    if (ins.ok && ins.status === 200 && ins.json) {
      const res = ins.json as {
        outcome?: { startNonce?: string; postNonce?: string; winner?: { kind?: string; val?: string | null } } | null;
        done?: { startNonce?: string; postNonce?: string; winner?: { kind?: string; val?: string | null } } | null;
      };
      const o = res.outcome;
      const d = res.done;
      const ok =
        o != null &&
        d != null &&
        o.startNonce === exp.startNonce &&
        o.postNonce === exp.postNonce &&
        o.winner?.kind === exp.winnerKind &&
        o.winner?.val === exp.winnerVal &&
        d.startNonce === exp.startNonce &&
        d.postNonce === exp.postNonce &&
        d.winner?.kind === exp.winnerKind &&
        d.winner?.val === exp.winnerVal &&
        o.winner?.val !== "evil_overwrite";
      sdk.always(
        "restate_race_combinator_deterministic",
        ok,
        `wf=${wfId}_exp=${exp.winnerKind}:${exp.winnerVal}_got=${o?.winner?.kind}:${o?.winner?.val}_done=${d?.winner?.kind}_node=${node}`
      );
      if (!ok) {
        console.error(
          `DEFECT restate_race_combinator_deterministic wf=${wfId} exp=${JSON.stringify(exp)} got=${JSON.stringify(res)}`
        );
        await sdk.flush();
      } else {
        sdk.reachable("race_workflow_verified");
      }
    }
    return;
  }

  const seq = nextRaceSeq++;
  const wfId = `rwf_${seq}_${sdk.randomU32().toString(16)}`;
  const tag = `rt_${seq}`;
  const decision = `yes_${seq}_${sdk.randomU32().toString(16)}`;

  const start = await req(`${pickIngress()}/RaceWorkflow/${wfId}/run/send`, "POST", { tag }, undefined, 1800);
  if (!start.ok || (start.status !== 200 && start.status !== 202)) return;

  // Race approval right against the 25ms sleep timer!
  const delayMs = sdk.randomInt(40);
  if (delayMs > 0) await Bun.sleep(delayMs);
  await req(`${pickIngress()}/RaceWorkflow/${wfId}/approve`, "POST", { decision }, undefined, 1500);

  const att = await req(
    `${pickIngress()}/restate/workflow/RaceWorkflow/${wfId}/attach`,
    "GET",
    undefined,
    undefined,
    2200
  );
  if (att.ok && att.status === 200 && att.json) {
    const res = att.json as {
      startNonce?: string;
      postNonce?: string;
      winner?: { kind?: string; val?: string | null };
    };
    if (res.startNonce && res.postNonce && res.winner?.kind) {
      ackedRaces.set(wfId, {
        tag,
        startNonce: res.startNonce,
        postNonce: res.postNonce,
        winnerKind: res.winner.kind,
        winnerVal: res.winner.val ?? null,
      });
      sdk.reachable(`race_winner_${res.winner.kind}`);
      sdk.explore("race_winner", `${res.winner.kind}_${Math.min(10, ackedRaces.size)}`);
    }
  }
}

// Op 4: ScatterGather RestatePromise.all fan-out/fan-in + Idempotency-Key replay
async function opScatterGather(): Promise<void> {
  const shouldReplay = ackedFanouts.size > 0 && sdk.randomInt(2) === 0;
  if (shouldReplay) {
    const ids = Array.from(ackedFanouts.keys());
    const batchId = ids[sdk.randomInt(ids.length)];
    const exp = ackedFanouts.get(batchId)!;
    const node = pickIngress();

    const r = await req(
      `${node}/ScatterGather/fanout`,
      "POST",
      { batchId, amount: exp.amount },
      { "idempotency-key": `sgik_${batchId}` },
      2200
    );
    if (r.ok && r.status === 200 && r.json) {
      const res = r.json as {
        batchNonce?: string;
        finishNonce?: string;
        results?: Array<{ shard: string; hits: number; shardNonce: string }>;
      };
      let allMatch = res.batchNonce === exp.batchNonce && res.finishNonce === exp.finishNonce;
      if (allMatch && Array.isArray(res.results) && res.results.length === 4) {
        for (const item of res.results) {
          if (exp.shards[item.shard] !== item.shardNonce || item.hits !== 1) {
            allMatch = false;
          }
        }
      } else {
        allMatch = false;
      }
      sdk.always(
        "restate_fanout_idempotent_replay",
        allMatch,
        `batch=${batchId}_b=${res.batchNonce}_f=${res.finishNonce}_node=${node}`
      );
      if (!allMatch) {
        console.error(
          `DEFECT restate_fanout_idempotent_replay batch=${batchId} exp=${JSON.stringify(exp)} got=${JSON.stringify(res)}`
        );
        await sdk.flush();
      } else {
        sdk.reachable("fanout_replay_verified");
      }
    }
    return;
  }

  const seq = nextFanoutSeq++;
  const batchId = `sg_${seq}_${sdk.randomU32().toString(16)}`;
  const amount = sdk.randomInt(20) + 1;
  const node = pickIngress();
  const r = await req(
    `${node}/ScatterGather/fanout`,
    "POST",
    { batchId, amount },
    { "idempotency-key": `sgik_${batchId}` },
    2400
  );
  if (r.ok && r.status === 200 && r.json) {
    const res = r.json as {
      batchNonce?: string;
      finishNonce?: string;
      results?: Array<{ shard: string; hits: number; shardNonce: string }>;
    };
    if (res.batchNonce && res.finishNonce && Array.isArray(res.results) && res.results.length === 4) {
      const shards: Record<string, string> = {};
      let exactOnce = true;
      for (const item of res.results) {
        shards[item.shard] = item.shardNonce;
        if (item.hits !== 1) exactOnce = false;
      }
      sdk.always("restate_fanout_exactly_once", exactOnce, `batch=${batchId}_node=${node}`);
      if (!exactOnce) {
        console.error(`DEFECT restate_fanout_exactly_once batch=${batchId} res=${JSON.stringify(res)}`);
        await sdk.flush();
      }
      ackedFanouts.set(batchId, {
        amount,
        batchNonce: res.batchNonce,
        finishNonce: res.finishNonce,
        shards,
      });
      sdk.reachable("fanout_acked");
    }
  }
}

// Op 5: Global verification (Escrow conservation, Shard durability, Admin SQL introspection)
async function opVerify(): Promise<void> {
  // 1. Audit both Escrow Virtual Objects
  for (const escrowId of ["escrow_1", "escrow_2"]) {
    const node = pickIngress();
    const r = await req(`${node}/Escrow/${escrowId}/audit`, "POST", {}, undefined, 1800);
    if (r.ok && r.status === 200 && r.json) {
      const a = r.json as {
        reserved?: number;
        confirmed?: number;
        released?: number;
        pending?: number;
        doubleConfirm?: number;
        doubleRelease?: number;
        conflict?: number;
        lateRelease?: number;
      };
      const conserved =
        a.reserved === (a.confirmed ?? 0) + (a.released ?? 0) + (a.pending ?? 0) &&
        (a.pending ?? -1) >= 0 &&
        a.doubleConfirm === 0 &&
        a.doubleRelease === 0 &&
        a.conflict === 0;
      sdk.always(
        "restate_escrow_conservation",
        conserved,
        `id=${escrowId}_res=${a.reserved}_conf=${a.confirmed}_rel=${a.released}_pend=${a.pending}_dc=${a.doubleConfirm}_dr=${a.doubleRelease}_cf=${a.conflict}_late=${a.lateRelease}`
      );
      if (!conserved) {
        console.error(`DEFECT restate_escrow_conservation ${escrowId} audit=${JSON.stringify(a)}`);
        await sdk.flush();
      } else if ((a.reserved ?? 0) > 0) {
        sdk.reachable("escrow_audit_ok");
        if ((a.released ?? 0) > 0) sdk.reachable("escrow_compensated_ok");
        if ((a.confirmed ?? 0) > 0) sdk.reachable("escrow_confirmed_ok");
        if ((a.lateRelease ?? 0) > 0) sdk.reachable("escrow_late_release_after_confirm");
      }
    }
  }

  // 2. Verify a random acknowledged ScatterGather batch directly on a Shard
  if (ackedFanouts.size > 0) {
    const ids = Array.from(ackedFanouts.keys());
    const batchId = ids[sdk.randomInt(ids.length)];
    const exp = ackedFanouts.get(batchId)!;
    const shardIdx = sdk.randomInt(4);
    const shard = `shard_${shardIdx}`;
    const node = pickIngress();
    const g = await req(`${node}/Shard/${shard}/inspectTx`, "POST", { batchId }, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const res = g.json as { hits?: number; shardNonce?: string | null };
      const ok = res.hits === 1 && res.shardNonce === exp.shards[shard];
      sdk.always(
        "restate_fanout_shard_durable",
        ok,
        `batch=${batchId}_shard=${shard}_hits=${res.hits}_nonce=${res.shardNonce}`
      );
      if (!ok) {
        console.error(`DEFECT restate_fanout_shard_durable batch=${batchId} shard=${shard} got=${JSON.stringify(res)} exp=${exp.shards[shard]}`);
        await sdk.flush();
      }
    }
  }

  // 3. Admin SQL query engine health check under faults
  const admin = pickAdmin();
  const q = await req(
    `${admin}/query`,
    "POST",
    { query: "SELECT count(*) AS cnt FROM sys_invocation" },
    { accept: "application/json" },
    1800
  );
  if (q.ok && q.status === 200) {
    sdk.reachable("admin_sql_query_ok");
  }
}

const WORKLOAD_FEATURES = [
  "state_box",
  "saga_adversary",
  "race_workflow",
  "scatter_gather",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.state_box) weighted.push([24, () => opStateBox()]);
    if (enabled.saga_adversary) weighted.push([28, () => opSagaAdversary(workerId)]);
    if (enabled.race_workflow) weighted.push([22, () => opRaceWorkflow()]);
    if (enabled.scatter_gather) weighted.push([16, () => opScatterGather()]);
    weighted.push([10, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(10) + 4);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn = Object.fromEntries(
    WORKLOAD_FEATURES.map((f) => [f, true])
  ) as Record<WorkloadFeature, boolean>;
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      state_box: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opStateBox();
          s.step += 1;
        },
      },
      saga_adversary: {
        weight: 3,
        apply: async (ctx, s) => {
          await opSagaAdversary(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      race_workflow: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opRaceWorkflow();
          s.step += 1;
        },
      },
      scatter_gather: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opScatterGather();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
