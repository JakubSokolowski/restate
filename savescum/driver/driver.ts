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

const CTRL_ADDR = process.env.RESTATE_CTRL_ADDR ?? "http://restate1:5122/";
const WORKER_URI = process.env.WORKER_URI ?? "http://worker:9080";

const WORKER_COUNT = 3;
const BANK_ACCOUNTS = 6;
const BANK_INITIAL = 1000;
const BANK_TOTAL = BANK_ACCOUNTS * BANK_INITIAL;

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
    // Disable HTTP/1.1 keep-alive pooling so Bun fetch never silently retries a POST on socket reset
    const headers: Record<string, string> = { connection: "close", ...(extraHeaders ?? {}) };
    if (body !== undefined) {
      headers["content-type"] = "application/json";
    }
    const res = await fetch(url, {
      method,
      headers: Object.keys(headers).length > 0 ? headers : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    if (res.status === 200 || res.status === 201) {
      if (text.length === 0) {
        // Truncated HTTP body mid-kill/power-loss must not be treated as a valid JSON response
        return { ok: false, status: 0, json: null };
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

function tcpProbe(host: string, port: number, timeoutMs = 400): Promise<boolean> {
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
  console.log(`driver: waiting for ${targets.map(([h, p]) => `${h}:${p}`).join(", ")}`);
  let lastChecks: boolean[] = targets.map(() => false);
  for (let attempt = 1; attempt <= 200; attempt++) {
    lastChecks = await Promise.all(targets.map(([h, p]) => tcpProbe(h, p, 300)));
    if (lastChecks.every(Boolean)) {
      console.log(`driver: all ${targets.length} endpoints listening attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  const summary = targets.map(([h, p], i) => `${h}:${p}=${lastChecks[i] ? "up" : "down"}`).join(",");
  throw new Error(`ports_timeout:${summary}`);
}

async function provisionCluster(): Promise<void> {
  console.log("driver: provisioning 3-node replicated Restate cluster via restatectl");
  for (let attempt = 1; attempt <= 60; attempt++) {
    const proc = Bun.spawn(
      [
        "/usr/local/bin/restatectl",
        "--address",
        CTRL_ADDR,
        "--yes",
        "provision",
        "--num-partitions",
        "2",
        "--log-provider",
        "replicated",
        "--log-replication",
        "2",
        "--partition-replication",
        "3",
      ],
      { stdout: "pipe", stderr: "pipe" }
    );
    const code = await proc.exited;
    const stdout = await new Response(proc.stdout).text();
    const stderr = await new Response(proc.stderr).text();
    if (code === 0 || stderr.includes("already provisioned") || stdout.includes("already provisioned")) {
      console.log(`driver: cluster provisioned attempt=${attempt} code=${code}`);
      return;
    }
    if (attempt % 10 === 0) {
      console.log(`driver: provision retry attempt=${attempt} code=${code} err=${stderr.slice(0, 200)}`);
    }
    await Bun.sleep(250);
  }
  throw new Error("failed to provision 3-node Restate cluster");
}

async function waitForAdminHealth(): Promise<void> {
  let lastStatuses: string[] = [];
  for (let attempt = 1; attempt <= 120; attempt++) {
    let okCount = 0;
    lastStatuses = [];
    for (const admin of ADMIN_NODES) {
      try {
        const res = await fetch(`${admin}/health`, { signal: AbortSignal.timeout(400) });
        lastStatuses.push(`${admin}=${res.status}`);
        if (res.status === 200) okCount += 1;
      } catch (e) {
        lastStatuses.push(`${admin}=err:${String(e).slice(0, 30)}`);
      }
    }
    if (okCount === ADMIN_NODES.length) {
      console.log(`driver: all ${okCount} Restate admin endpoints healthy attempt=${attempt}`);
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
      console.log(`driver: worker deployment registered status=${r.status} attempt=${attempt}`);
      return;
    }
    await Bun.sleep(150);
  }
  throw new Error(`register_worker_failed:${lastInfo}`);
}

async function initBank(): Promise<void> {
  let lastInfo = "";
  for (let attempt = 1; attempt <= 40; attempt++) {
    const ingress = INGRESS_NODES[attempt % INGRESS_NODES.length];
    const r = await req(
      `${ingress}/Bank/main/init`,
      "POST",
      { accounts: BANK_ACCOUNTS, initialBalance: BANK_INITIAL },
      undefined,
      2500
    );
    lastInfo = `status=${r.status}_body=${JSON.stringify(r.json).slice(0, 80)}`;
    if (r.ok && r.status === 200) {
      console.log(`driver: Bank initialized attempt=${attempt}`);
      return;
    }
    await Bun.sleep(150);
  }
  throw new Error(`init_bank_failed:${lastInfo}`);
}

try {
  await waitForPorts();
  await waitForAdminHealth();
  await registerWorker();
  await initBank();
} catch (err) {
  const msg = err instanceof Error ? err.message : String(err);
  console.error(`driver: boot failed: ${msg}`);
  sdk.setupComplete();
  await sdk.flush();
  await Bun.sleep(100);
  sdk.always("restate_boot_succeeded", false, msg);
  await sdk.flush();
  while (true) {
    await Bun.sleep(1000);
  }
}
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting Restate durable execution ${prepared.engine} workload`);

function pickIngress(): string {
  return sdk.randomChoice(INGRESS_NODES);
}

// 1. Confirmed durable Ledger entries
const ackedEntries = new Map<number, { tag: string; len: number; node: string }>();
let nextEntryId = 1;

// 2. Clean per-worker monotonic Virtual Object keys
interface MonoTracker {
  key: string;
  ackedVer: number;
  clean: boolean;
}
let nextMonoSeq = 1;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  key: `mono_${nextMonoSeq++}`,
  ackedVer: 0,
  clean: true,
}));
const allAckedMono = new Map<string, { ackedVer: number; clean: boolean }>();

// 3. Clean create-once, clear-once entries in Ledger/del
let nextDelId = 1;
const liveDelIds: number[] = [];
const deletedIds = new Set<number>();

// 4. Virtual Object exclusive lock race slots
let nextLockSlot = 1;

// 5. Cross-object durable RPC transactions (Sender -> Receiver)
const ackedTxs = new Map<string, { to: string; amount: number }>();
let nextTxSeq = 1;

// 6. Idempotency-Key records
const ackedIdem = new Map<string, { token: string; execNonce: string; node: string }>();
let nextIdemSeq = 1;

// 7. Workflows
const ackedWorkflows = new Map<string, { tag: string; runNonce: string }>();
let nextWfSeq = 1;

// 8. Delayed sends (Sender -> Receiver with delay)
const ackedDelayed = new Map<string, { to: string }>();
let nextDelaySeq = 1;

// 9. Awakeable gates
const resolvedAwakeables = new Map<string, { tag: string; val: string; preNonce: string }>();
let nextAwkSeq = 1;

async function opLedgerAppend(workerId: number): Promise<void> {
  const id = nextEntryId++;
  const tag = `e_${id}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const payload = `${tag}_` + "P".repeat(256 + sdk.randomInt(2048));
  const node = pickIngress();
  const r = await req(`${node}/Ledger/main/append`, "POST", { id, tag, payload }, undefined, 1800);
  if (r.ok && r.status === 200 && r.json && (r.json as Record<string, unknown>).id === id) {
    ackedEntries.set(id, { tag, len: payload.length, node });
    sdk.reachable("ledger_append_acked");
    sdk.explore("acked_entries", String(Math.min(40, ackedEntries.size)));
  } else {
    sdk.reachable("ledger_append_failed");
  }
}

async function opMonoStep(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  const node = pickIngress();
  const r = await req(
    `${node}/Ledger/${tracker.key}/monoStep`,
    "POST",
    { expectedVer: tracker.ackedVer },
    undefined,
    1800
  );
  if (r.ok && r.status === 200 && r.json) {
    const res = r.json as { ok?: boolean; ver?: number };
    if (tracker.clean) {
      const exact = res.ok === true && res.ver === tracker.ackedVer + 1;
      sdk.always(
        "restate_mono_step_exact",
        exact,
        `key=${tracker.key}_got=${res.ver}_exp=${tracker.ackedVer + 1}_node=${node}`
      );
      if (!exact) {
        console.error(
          `DEFECT restate_mono_step_exact key=${tracker.key} got=${res.ver} exp=${tracker.ackedVer + 1} ok=${res.ok} node=${node}`
        );
        await sdk.flush();
      }
    }
    if (typeof res.ver === "number" && res.ver > tracker.ackedVer) {
      tracker.ackedVer = res.ver;
      allAckedMono.set(tracker.key, { ackedVer: res.ver, clean: tracker.clean });
      sdk.reachable("mono_step_acked");
      sdk.explore("mono_ver", String(Math.min(20, res.ver)));
      return;
    }
  }
  const existing = allAckedMono.get(tracker.key);
  if (existing) existing.clean = false;
  workerMono[workerId] = {
    key: `mono_${nextMonoSeq++}`,
    ackedVer: 0,
    clean: true,
  };
  sdk.reachable("mono_step_failed");
}

async function opBankTransfer(): Promise<void> {
  const from = sdk.randomInt(BANK_ACCOUNTS) + 1;
  let to = sdk.randomInt(BANK_ACCOUNTS) + 1;
  if (to === from) to = (to % BANK_ACCOUNTS) + 1;
  const amount = sdk.randomInt(50) + 1;
  const node = pickIngress();
  const r = await req(`${node}/Bank/main/transfer`, "POST", { from, to, amount }, undefined, 1800);
  if (r.ok && r.status === 200) {
    sdk.reachable("bank_transfer_acked");
  }
}

async function opCrossObjectRpc(workerId: number): Promise<void> {
  const seq = nextTxSeq++;
  const txId = `tx_${seq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const to = `r_${(seq % 3) + 1}`;
  const amount = sdk.randomInt(20) + 1;
  const node = pickIngress();
  const r = await req(
    `${node}/Sender/s_${workerId}/send`,
    "POST",
    { txId, to, amount },
    { "idempotency-key": `ik_${txId}` },
    2200
  );
  if (r.ok && r.status === 200 && r.json) {
    const res = r.json as { ok?: boolean; receiverHits?: number };
    const exactOnce = res.receiverHits === 1;
    sdk.always(
      "restate_rpc_exactly_once",
      exactOnce,
      `txId=${txId}_hits=${res.receiverHits}_node=${node}`
    );
    if (!exactOnce) {
      console.error(
        `DEFECT restate_rpc_exactly_once txId=${txId} receiverHits=${res.receiverHits} node=${node}`
      );
      await sdk.flush();
    }
    ackedTxs.set(txId, { to, amount });
    sdk.reachable("rpc_send_acked");
  }
}

async function opIdempotency(workerId: number): Promise<void> {
  const shouldRetry = ackedIdem.size > 0 && sdk.randomInt(2) === 0;
  if (!shouldRetry) {
    const seq = nextIdemSeq++;
    const key = `idem_${seq}_${sdk.randomU32().toString(16)}`;
    const token = `tok_${seq}_w${workerId}`;
    const node = pickIngress();
    const r = await req(
      `${node}/IdempotentOps/compute`,
      "POST",
      { token },
      { "idempotency-key": key },
      2200
    );
    if (r.ok && r.status === 200 && r.json) {
      const res = r.json as { token?: string; execNonce?: string };
      if (res.execNonce) {
        ackedIdem.set(key, { token, execNonce: res.execNonce, node });
        sdk.reachable("idem_first_acked");
      }
    }
  } else {
    const keys = Array.from(ackedIdem.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const exp = ackedIdem.get(key)!;
    const node = pickIngress();
    const r = await req(
      `${node}/IdempotentOps/compute`,
      "POST",
      { token: exp.token },
      { "idempotency-key": key },
      2200
    );
    if (r.ok && r.status === 200 && r.json) {
      const res = r.json as { execNonce?: string };
      const same = res.execNonce === exp.execNonce;
      sdk.always(
        "restate_idempotency_exact_replay",
        same,
        `key=${key}_exp=${exp.execNonce}_got=${res.execNonce}_orig=${exp.node}_retry=${node}`
      );
      if (!same) {
        console.error(
          `DEFECT restate_idempotency_exact_replay key=${key} exp=${exp.execNonce} got=${res.execNonce}`
        );
        await sdk.flush();
      } else {
        sdk.reachable("idem_replay_verified");
      }
    }
  }
}

async function opWorkflow(): Promise<void> {
  const shouldCheck = ackedWorkflows.size > 0 && sdk.randomInt(2) === 0;
  if (!shouldCheck) {
    const seq = nextWfSeq++;
    const wfId = `wf_${seq}_${sdk.randomU32().toString(16)}`;
    const tag = `wtag_${seq}`;
    const node = pickIngress();
    const r = await req(`${node}/OrderWorkflow/${wfId}/run`, "POST", { tag }, undefined, 2200);
    if (r.ok && r.status === 200 && r.json) {
      const res = r.json as { runNonce?: string; done?: boolean };
      if (res.runNonce && res.done) {
        ackedWorkflows.set(wfId, { tag, runNonce: res.runNonce });
        sdk.reachable("workflow_completed");
      }
    }
  } else {
    const ids = Array.from(ackedWorkflows.keys());
    const wfId = ids[sdk.randomInt(ids.length)];
    const exp = ackedWorkflows.get(wfId)!;
    const node = pickIngress();
    // Re-submitting the same workflow ID must either be rejected (409) or return the exact same runNonce, never re-execute!
    const r = await req(`${node}/OrderWorkflow/${wfId}/run`, "POST", { tag: exp.tag }, undefined, 2200);
    if (r.ok && r.status === 409) {
      sdk.always("restate_workflow_runs_once", true);
      sdk.reachable("workflow_duplicate_rejected");
    } else if (r.ok && r.status === 200 && r.json) {
      const res = r.json as { runNonce?: string };
      const same = res.runNonce === exp.runNonce;
      sdk.always(
        "restate_workflow_runs_once",
        same,
        `wfId=${wfId}_exp=${exp.runNonce}_got=${res.runNonce}_node=${node}`
      );
      if (!same) {
        console.error(
          `DEFECT restate_workflow_runs_once wfId=${wfId} exp=${exp.runNonce} got=${res.runNonce}`
        );
        await sdk.flush();
      } else {
        sdk.reachable("workflow_replay_verified");
      }
    }
    const st = await req(`${pickIngress()}/OrderWorkflow/${wfId}/getStatus`, "POST", {}, undefined, 1800);
    if (st.ok && st.status === 200 && st.json) {
      const res = st.json as { tag?: string; runNonce?: string; done?: boolean };
      const durable = res.done === true && res.runNonce === exp.runNonce && res.tag === exp.tag;
      sdk.always("restate_workflow_state_durable", durable, `wfId=${wfId}_got=${res.runNonce}_done=${res.done}`);
      if (!durable) {
        console.error(`DEFECT restate_workflow_state_durable wfId=${wfId} got=${JSON.stringify(res)} exp=${JSON.stringify(exp)}`);
        await sdk.flush();
      }
    }
  }
}

async function opVoLockRace(): Promise<void> {
  const slot = nextLockSlot++;
  const n1 = pickIngress();
  const n2 = pickIngress();
  const [r1, r2] = await Promise.all([
    req(`${n1}/Ledger/lock_${slot}/lockClaim`, "POST", { owner: "a" }, undefined, 1500),
    req(`${n2}/Ledger/lock_${slot}/lockClaim`, "POST", { owner: "b" }, undefined, 1500),
  ]);
  const w1 = r1.ok && r1.status === 200 && (r1.json as { won?: boolean } | null)?.won === true;
  const w2 = r2.ok && r2.status === 200 && (r2.json as { won?: boolean } | null)?.won === true;
  const ok = !(w1 && w2);
  sdk.always("restate_vo_mutual_exclusion", ok, `slot=${slot}_n1=${n1}_n2=${n2}`);
  if (!ok) {
    console.error(`DEFECT restate_vo_mutual_exclusion slot=${slot} BOTH owners won!`);
    await sdk.flush();
  }
  if (w1 || w2) sdk.reachable("vo_lock_winner");
}

async function opDeleteLifecycle(): Promise<void> {
  const node = pickIngress();
  const shouldDel = liveDelIds.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDel) {
    const id = nextDelId++;
    const r = await req(
      `${node}/Ledger/del/append`,
      "POST",
      { id, tag: `d_${id}`, payload: "D".repeat(512) },
      undefined,
      1800
    );
    if (r.ok && r.status === 200) {
      liveDelIds.push(id);
      sdk.reachable("del_entry_created");
    }
  } else {
    const idx = sdk.randomInt(liveDelIds.length);
    const id = liveDelIds[idx];
    liveDelIds.splice(idx, 1);
    const r = await req(`${node}/Ledger/del/remove`, "POST", { id }, undefined, 1800);
    if (r.ok && r.status === 200) {
      deletedIds.add(id);
      sdk.reachable("del_entry_cleared");
    }
  }
}

async function opDelayedSend(workerId: number): Promise<void> {
  const seq = nextDelaySeq++;
  const txId = `dtx_${seq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const to = `r_${(seq % 3) + 1}`;
  const amount = sdk.randomInt(15) + 1;
  const node = pickIngress();
  const r = await req(
    `${node}/Sender/sd_${workerId}/sendDelayed`,
    "POST",
    { txId, to, amount },
    { "idempotency-key": `dik_${txId}` },
    2000
  );
  if (r.ok && r.status === 200 && r.json && (r.json as { ok?: boolean }).ok) {
    ackedDelayed.set(txId, { to });
    sdk.reachable("delayed_send_acked");
  }
}

async function opAwakeable(): Promise<void> {
  const shouldCheck = resolvedAwakeables.size > 0 && sdk.randomInt(3) === 0;
  if (shouldCheck) {
    const keys = Array.from(resolvedAwakeables.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const exp = resolvedAwakeables.get(key)!;
    const node = pickIngress();
    const g = await req(`${node}/AwakeableGate/${key}/getPending`, "POST", {}, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const res = g.json as { resolved?: { preNonce?: string; val?: string; tag?: string } | null };
      const ok =
        res.resolved != null &&
        res.resolved.val === exp.val &&
        res.resolved.tag === exp.tag &&
        res.resolved.preNonce === exp.preNonce;
      sdk.always("restate_awakeable_durable", ok, `key=${key}_node=${node}`);
      if (!ok) {
        console.error(`DEFECT restate_awakeable_durable key=${key} got=${JSON.stringify(res)} exp=${JSON.stringify(exp)}`);
        await sdk.flush();
      }
    }
    return;
  }

  const seq = nextAwkSeq++;
  const key = `awk_${seq}_${sdk.randomU32().toString(16)}`;
  const tag = `atag_${seq}`;
  const payloadVal = `pval_${seq}_${sdk.randomU32().toString(16)}`;
  const node = pickIngress();
  const start = await req(
    `${node}/AwakeableGate/${key}/awaitSignal/send`,
    "POST",
    { tag },
    { "idempotency-key": `aik_${key}` },
    2000
  );
  if (!start.ok || (start.status !== 200 && start.status !== 202) || !start.json) return;
  const invId = (start.json as { invocationId?: string }).invocationId;
  if (!invId) return;

  let awakeableId: string | null = null;
  for (let i = 0; i < 12; i++) {
    const p = await req(`${pickIngress()}/AwakeableGate/${key}/getPending`, "POST", {}, undefined, 1000);
    if (p.ok && p.status === 200 && p.json) {
      const pend = (p.json as { pendingAwakeable?: string | null }).pendingAwakeable;
      if (pend) {
        awakeableId = pend;
        break;
      }
    }
    await Bun.sleep(25);
  }
  if (!awakeableId) return;

  const resv = await req(
    `${pickIngress()}/restate/awakeables/${awakeableId}/resolve`,
    "POST",
    payloadVal,
    undefined,
    2000
  );
  if (!resv.ok || (resv.status !== 200 && resv.status !== 202 && resv.status !== 204)) return;

  const att = await req(`${pickIngress()}/restate/invocation/${invId}/attach`, "GET", undefined, undefined, 2200);
  if (att.ok && att.status === 200 && att.json) {
    const out = att.json as { preNonce?: string; val?: string; tag?: string };
    const exact = out.val === payloadVal && out.tag === tag && typeof out.preNonce === "string";
    sdk.always("restate_awakeable_exact_resolution", exact, `key=${key}_val=${out.val}_exp=${payloadVal}`);
    if (!exact) {
      console.error(`DEFECT restate_awakeable_exact_resolution key=${key} got=${JSON.stringify(out)}`);
      await sdk.flush();
    } else {
      resolvedAwakeables.set(key, { tag, val: payloadVal, preNonce: out.preNonce! });
      sdk.reachable("awakeable_resolved");
    }
  }
}

async function opVerify(): Promise<void> {
  const node = pickIngress();

  // 1. Bank conservation of money
  const audit = await req(
    `${node}/Bank/main/audit`,
    "POST",
    { accounts: BANK_ACCOUNTS },
    undefined,
    1800
  );
  if (audit.ok && audit.status === 200 && audit.json) {
    const res = audit.json as { total?: number; min?: number; count?: number };
    const ok = res.total === BANK_TOTAL && (res.min ?? -1) >= 0 && res.count === BANK_ACCOUNTS;
    sdk.always(
      "restate_conservation_of_money",
      ok,
      `total=${res.total}_min=${res.min}_cnt=${res.count}_node=${node}`
    );
    if (!ok) {
      console.error(
        `DEFECT restate_conservation_of_money total=${res.total} min=${res.min} cnt=${res.count}`
      );
      await sdk.flush();
    } else {
      sdk.reachable("bank_audit_ok");
    }
  }

  // 2. Acked Ledger durability & data integrity
  if (ackedEntries.size > 0) {
    const ids = Array.from(ackedEntries.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = ackedEntries.get(id)!;
    const g = await req(`${node}/Ledger/main/get`, "POST", { id }, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const res = g.json as { found?: boolean; entry?: { tag?: string; len?: number } | null };
      const exists = res.found === true && res.entry != null;
      sdk.always("restate_acked_state_durable", exists, `id=${id}_ackedOn=${exp.node}_readOn=${node}`);
      if (!exists) {
        console.error(`DEFECT restate_acked_state_durable entry id=${id} missing on ${node}!`);
        await sdk.flush();
      } else {
        const intact = res.entry!.tag === exp.tag && res.entry!.len === exp.len;
        sdk.always("restate_state_data_intact", intact, `id=${id}_gotTag=${res.entry!.tag}`);
        if (!intact) {
          console.error(`DEFECT restate_state_data_intact id=${id} got=${JSON.stringify(res.entry)}`);
          await sdk.flush();
        }
      }
    }
  }

  // 3. Clean monotonic Virtual Object state non-rollback
  if (allAckedMono.size > 0) {
    const keys = Array.from(allAckedMono.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const exp = allAckedMono.get(key)!;
    const g = await req(`${node}/Ledger/${key}/getVer`, "POST", {}, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const gotVer = Number((g.json as { ver?: number }).ver ?? 0);
      if (exp.clean) {
        const ok = gotVer >= exp.ackedVer;
        sdk.always("restate_mono_no_rollback", ok, `key=${key}_got=${gotVer}_exp=${exp.ackedVer}`);
        if (!ok) {
          console.error(`DEFECT restate_mono_no_rollback key=${key} got=${gotVer} < acked=${exp.ackedVer}`);
          await sdk.flush();
        }
      }
    }
  }

  // 4. Cross-object RPC durability & exactly-once count
  if (ackedTxs.size > 0) {
    const txIds = Array.from(ackedTxs.keys());
    const txId = txIds[sdk.randomInt(txIds.length)];
    const exp = ackedTxs.get(txId)!;
    const g = await req(`${node}/Receiver/${exp.to}/inspectTx`, "POST", { txId }, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const hits = Number((g.json as { hits?: number }).hits ?? 0);
      const durable = hits >= 1;
      const exact = hits === 1;
      sdk.always("restate_rpc_effect_durable", durable, `txId=${txId}_hits=${hits}`);
      sdk.always("restate_rpc_exactly_once", exact, `txId=${txId}_hits=${hits}`);
      if (!durable || !exact) {
        console.error(`DEFECT restate_rpc txId=${txId} hits=${hits} on ${node}`);
        await sdk.flush();
      }
    }
  }

  // 5. Cleared state stays deleted
  if (deletedIds.size > 0) {
    const ids = Array.from(deletedIds);
    const id = ids[sdk.randomInt(ids.length)];
    const g = await req(`${node}/Ledger/del/get`, "POST", { id }, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const found = (g.json as { found?: boolean }).found === true;
      sdk.always("restate_delete_stays_deleted", !found, `id=${id}_node=${node}`);
      if (found) {
        console.error(`DEFECT restate_delete_stays_deleted id=${id} resurrected on ${node}!`);
        await sdk.flush();
      }
    }
  }

  // 6. Delayed send executes at most once
  if (ackedDelayed.size > 0) {
    const txIds = Array.from(ackedDelayed.keys());
    const txId = txIds[sdk.randomInt(txIds.length)];
    const exp = ackedDelayed.get(txId)!;
    const g = await req(`${node}/Receiver/${exp.to}/inspectTx`, "POST", { txId }, undefined, 1800);
    if (g.ok && g.status === 200 && g.json) {
      const hits = Number((g.json as { hits?: number }).hits ?? 0);
      const ok = hits <= 1;
      sdk.always("restate_delayed_send_at_most_once", ok, `txId=${txId}_hits=${hits}_node=${node}`);
      if (!ok) {
        console.error(`DEFECT restate_delayed_send_at_most_once txId=${txId} hits=${hits}`);
        await sdk.flush();
      } else if (hits === 1) {
        sdk.reachable("delayed_send_delivered");
      }
    }
  }
}

const WORKLOAD_FEATURES = [
  "ledger_append",
  "mono_step",
  "bank_transfer",
  "cross_object_rpc",
  "idempotency",
  "workflow",
  "delayed_send",
  "awakeable",
  "vo_lock_race",
  "delete_lifecycle",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.ledger_append) weighted.push([16, () => opLedgerAppend(workerId)]);
    if (enabled.mono_step) weighted.push([14, () => opMonoStep(workerId)]);
    if (enabled.bank_transfer) weighted.push([12, () => opBankTransfer()]);
    if (enabled.cross_object_rpc) weighted.push([12, () => opCrossObjectRpc(workerId)]);
    if (enabled.idempotency) weighted.push([10, () => opIdempotency(workerId)]);
    if (enabled.workflow) weighted.push([8, () => opWorkflow()]);
    if (enabled.delayed_send) weighted.push([6, () => opDelayedSend(workerId)]);
    if (enabled.awakeable) weighted.push([6, () => opAwakeable()]);
    if (enabled.vo_lock_race) weighted.push([5, () => opVoLockRace()]);
    if (enabled.delete_lifecycle) weighted.push([4, () => opDeleteLifecycle()]);
    weighted.push([7, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(12) + 4);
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
      ledger_append: {
        weight: 2,
        apply: async (ctx, s) => {
          await opLedgerAppend(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      mono_step: {
        weight: 2,
        apply: async (ctx, s) => {
          await opMonoStep(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      bank_transfer: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opBankTransfer();
          s.step += 1;
        },
      },
      cross_object_rpc: {
        weight: 2,
        apply: async (ctx, s) => {
          await opCrossObjectRpc(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      idempotency: {
        weight: 2,
        apply: async (ctx, s) => {
          await opIdempotency(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      workflow: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opWorkflow();
          s.step += 1;
        },
      },
      delayed_send: {
        weight: 1,
        apply: async (ctx, s) => {
          await opDelayedSend(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      awakeable: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opAwakeable();
          s.step += 1;
        },
      },
      vo_lock_race: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opVoLockRace();
          s.step += 1;
        },
      },
      delete_lifecycle: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opDeleteLifecycle();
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
