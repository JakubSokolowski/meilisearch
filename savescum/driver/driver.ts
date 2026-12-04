import * as sdk from "./savescum.ts";

const MEILI_URL = (process.env.MEILI_URL ?? "http://meilisearch:7700").replace(/\/+$/, "");
const INDEX = "docs";
const WORKER_COUNT = 3;

interface ApiResp {
  ok: boolean;
  status: number;
  json: Record<string, unknown> | null;
}

async function req(
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 1500
): Promise<ApiResp> {
  try {
    const res = await fetch(`${MEILI_URL}${path}`, {
      method,
      headers: body !== undefined ? { "content-type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    let json: Record<string, unknown> | null = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text) as Record<string, unknown>;
      } catch {
        // Truncated HTTP body mid-kill/power-loss is a transport error, not a valid 200 response
        return { ok: false, status: 0, json: null };
      }
    }
    return { ok: true, status: res.status, json };
  } catch {
    return { ok: false, status: 0, json: null };
  }
}

async function waitTask(
  uid: number,
  maxWaitMs = 3000
): Promise<{ status: string; error?: Record<string, unknown> } | null> {
  const deadline = Date.now() + maxWaitMs;
  while (Date.now() < deadline) {
    const r = await req("GET", `/tasks/${uid}`, undefined, 800);
    if (r.ok && r.status === 404) {
      return { status: "missing_404" };
    }
    if (r.ok && r.status === 200 && r.json) {
      const st = String(r.json.status ?? "");
      if (st === "succeeded" || st === "failed" || st === "canceled") {
        return {
          status: st,
          error: (r.json.error as Record<string, unknown> | undefined) ?? undefined,
        };
      }
    }
    await Bun.sleep(40);
  }
  return null;
}

async function waitForReady(): Promise<void> {
  console.log(`driver: waiting for Meilisearch at ${MEILI_URL}`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    const r = await req("GET", "/health", undefined, 500);
    if (r.ok && r.status === 200 && r.json?.status === "available") {
      console.log(`driver: Meilisearch healthy attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for Meilisearch");
}

async function initIndex(): Promise<void> {
  const create = await req("POST", "/indexes", { uid: INDEX, primaryKey: "id" }, 2000);
  if (create.ok && create.json && typeof create.json.taskUid === "number") {
    await waitTask(create.json.taskUid as number, 5000);
  }
  const settings = await req(
    "PATCH",
    `/indexes/${INDEX}/settings`,
    {
      filterableAttributes: ["tag", "kind", "ver"],
      sortableAttributes: ["ver", "seq"],
      searchableAttributes: ["token", "tag", "body"],
    },
    2000
  );
  if (settings.ok && settings.json && typeof settings.json.taskUid === "number") {
    const res = await waitTask(settings.json.taskUid as number, 5000);
    if (res?.status === "succeeded") {
      console.log("driver: Meilisearch index and settings ready");
      return;
    }
  }
  throw new Error("failed to initialize Meilisearch index");
}

await waitForReady();
await initIndex();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting Meilisearch ${prepared.engine} workload`);

// Confirmed tasks that returned 202 Accepted (must never vanish with 404 or fail with internal error)
const acceptedTaskUids = new Set<number>();

// Confirmed append-only documents (task returned status === "succeeded")
const ackedDocs = new Map<number, { tag: string; token: string; bodyLen: number }>();
let nextDocId = 1;

// Clean per-worker monotonic documents
interface MonoTracker {
  id: number;
  ackedVer: number;
  nextVer: number;
  clean: boolean;
}
let nextMonoId = 10000;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  id: nextMonoId++,
  ackedVer: 0,
  nextVer: 0,
  clean: true,
}));
const allAckedMono = new Map<number, { ackedVer: number; clean: boolean }>();

// Clean create-once, delete-once slots
let nextSlotId = 50000;
const liveSlots: Array<{ id: number; token: string }> = [];
const deletedSlots = new Map<number, { token: string }>();

function checkTaskOutcome(uid: number, outcome: { status: string; error?: Record<string, unknown> } | null): boolean {
  if (!outcome) return false;
  if (outcome.status === "missing_404") {
    sdk.always("meili_accepted_task_durable", false, `taskUid=${uid}_got=404`);
    console.error(`DEFECT meili_accepted_task_durable accepted taskUid=${uid} returned 404!`);
    void sdk.flush();
    return false;
  }
  sdk.always("meili_accepted_task_durable", true);
  if (outcome.status === "failed") {
    const errType = String(outcome.error?.type ?? "");
    const errCode = String(outcome.error?.code ?? "");
    const errMsg = String(outcome.error?.message ?? "").slice(0, 120);
    // Valid document mutations should never fail with an internal/system error
    const isInternal = errType === "internal" || errType === "system" || errCode === "internal";
    sdk.always(
      "meili_task_no_internal_error",
      !isInternal,
      `taskUid=${uid}_type=${errType}_code=${errCode}`
    );
    if (isInternal) {
      console.error(
        `DEFECT meili_task_no_internal_error taskUid=${uid} type=${errType} code=${errCode} msg=${errMsg}`
      );
      void sdk.flush();
    }
    return false;
  }
  sdk.always("meili_task_no_internal_error", true);
  return outcome.status === "succeeded";
}

async function opAddDocs(workerId: number): Promise<void> {
  const batchSize = sdk.randomInt(3) + 1;
  const batch: Array<Record<string, unknown>> = [];
  const entries: Array<{ id: number; tag: string; token: string; bodyLen: number }> = [];
  for (let i = 0; i < batchSize; i++) {
    const id = nextDocId++;
    const tag = `t_${id}_w${workerId}_${sdk.randomU32().toString(16)}`;
    const token = `tok${id}x${sdk.randomU32().toString(16)}`;
    const body = `${token} ` + "lorem ipsum dolor sit amet ".repeat(20 + sdk.randomInt(80));
    batch.push({ id, kind: "append", seq: id, ver: 1, tag, token, body });
    entries.push({ id, tag, token, bodyLen: body.length });
  }
  const r = await req("POST", `/indexes/${INDEX}/documents`, batch, 1200);
  if (r.ok && r.status === 202 && r.json && typeof r.json.taskUid === "number") {
    const uid = r.json.taskUid as number;
    acceptedTaskUids.add(uid);
    sdk.reachable("doc_task_enqueued");
    const outcome = await waitTask(uid, 2500);
    if (checkTaskOutcome(uid, outcome)) {
      for (const e of entries) {
        ackedDocs.set(e.id, { tag: e.tag, token: e.token, bodyLen: e.bodyLen });
      }
      sdk.reachable("doc_task_succeeded");
      sdk.explore("acked_doc_count", String(Math.min(40, ackedDocs.size)));
    }
  } else {
    sdk.reachable("doc_enqueue_failed");
  }
}

async function opMonoUpdate(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  const nextVer = tracker.nextVer + 1;
  tracker.nextVer = nextVer;
  const tag = `m_${tracker.id}_v${nextVer}`;
  const token = `mtok${tracker.id}v${nextVer}`;
  const r = await req(
    "PUT",
    `/indexes/${INDEX}/documents`,
    [{ id: tracker.id, kind: "mono", seq: nextVer, ver: nextVer, tag, token, body: `${token} monotonic` }],
    1200
  );
  if (r.ok && r.status === 202 && r.json && typeof r.json.taskUid === "number") {
    const uid = r.json.taskUid as number;
    acceptedTaskUids.add(uid);
    const outcome = await waitTask(uid, 2500);
    if (checkTaskOutcome(uid, outcome)) {
      tracker.ackedVer = nextVer;
      allAckedMono.set(tracker.id, { ackedVer: nextVer, clean: tracker.clean });
      sdk.reachable("mono_succeeded");
      sdk.explore("mono_ver", String(Math.min(20, nextVer)));
      return;
    }
  }
  const existing = allAckedMono.get(tracker.id);
  if (existing) existing.clean = false;
  workerMono[workerId] = {
    id: nextMonoId++,
    ackedVer: 0,
    nextVer: 0,
    clean: true,
  };
  sdk.reachable("mono_failed");
}

async function opSlotLifecycle(): Promise<void> {
  const shouldDelete = liveSlots.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDelete) {
    const id = nextSlotId++;
    const token = `stok${id}z${sdk.randomU32().toString(16)}`;
    const r = await req(
      "POST",
      `/indexes/${INDEX}/documents`,
      [{ id, kind: "slot", seq: id, ver: 1, tag: `s_${id}`, token, body: `${token} slot payload` }],
      1200
    );
    if (r.ok && r.status === 202 && r.json && typeof r.json.taskUid === "number") {
      const uid = r.json.taskUid as number;
      acceptedTaskUids.add(uid);
      const outcome = await waitTask(uid, 2500);
      if (checkTaskOutcome(uid, outcome)) {
        liveSlots.push({ id, token });
        sdk.reachable("slot_created");
      }
    }
  } else {
    const idx = sdk.randomInt(liveSlots.length);
    const slot = liveSlots[idx];
    liveSlots.splice(idx, 1);
    const r = await req("DELETE", `/indexes/${INDEX}/documents/${slot.id}`, undefined, 1200);
    if (r.ok && r.status === 202 && r.json && typeof r.json.taskUid === "number") {
      const uid = r.json.taskUid as number;
      acceptedTaskUids.add(uid);
      const outcome = await waitTask(uid, 2500);
      if (checkTaskOutcome(uid, outcome)) {
        deletedSlots.set(slot.id, { token: slot.token });
        sdk.reachable("slot_deleted");
      }
    }
  }
}

async function opVerify(): Promise<void> {
  // 1. Verify accepted tasks never vanish from /tasks/{uid} and never fail with internal error
  if (acceptedTaskUids.size > 0) {
    const uids = Array.from(acceptedTaskUids);
    const uid = uids[sdk.randomInt(uids.length)];
    const r = await req("GET", `/tasks/${uid}`, undefined, 1000);
    if (r.ok) {
      const exists = r.status === 200;
      sdk.always("meili_accepted_task_durable", exists, `taskUid=${uid}_status=${r.status}`);
      if (!exists) {
        console.error(`DEFECT meili_accepted_task_durable taskUid=${uid} status=${r.status}`);
        await sdk.flush();
      } else if (r.json?.status === "failed") {
        const err = (r.json.error as Record<string, unknown> | undefined) ?? {};
        const errType = String(err.type ?? "");
        const errCode = String(err.code ?? "");
        const isInternal = errType === "internal" || errType === "system" || errCode === "internal";
        sdk.always(
          "meili_task_no_internal_error",
          !isInternal,
          `taskUid=${uid}_type=${errType}_code=${errCode}`
        );
        if (isInternal) {
          console.error(
            `DEFECT meili_task_no_internal_error taskUid=${uid} err=${JSON.stringify(err)}`
          );
          await sdk.flush();
        }
      }
    }
  }

  // 2. Verify acked documents exist in direct store AND in search index
  if (ackedDocs.size > 0) {
    const ids = Array.from(ackedDocs.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = ackedDocs.get(id)!;

    const getRes = await req("GET", `/indexes/${INDEX}/documents/${id}`, undefined, 1000);
    if (getRes.ok && (getRes.status === 200 || getRes.status === 404)) {
      const exists = getRes.status === 200 && getRes.json !== null;
      sdk.always("meili_succeeded_doc_durable", exists, `id=${id}_status=${getRes.status}`);
      if (!exists) {
        console.error(`DEFECT meili_succeeded_doc_durable doc id=${id} status=${getRes.status}`);
        await sdk.flush();
      } else {
        const gotTag = String(getRes.json?.tag ?? "");
        const gotBodyLen = String(getRes.json?.body ?? "").length;
        const intact = gotTag === exp.tag && gotBodyLen === exp.bodyLen;
        sdk.always(
          "meili_doc_payload_intact",
          intact,
          `id=${id}_gotTag=${gotTag}_gotLen=${gotBodyLen}_expLen=${exp.bodyLen}`
        );
        if (!intact) {
          console.error(
            `DEFECT meili_doc_payload_intact id=${id} gotTag=${gotTag} expTag=${exp.tag}`
          );
          await sdk.flush();
        }
      }
    }

    const searchRes = await req(
      "POST",
      `/indexes/${INDEX}/search`,
      { q: exp.token, filter: `tag = "${exp.tag}"`, limit: 5 },
      1000
    );
    if (searchRes.ok && searchRes.status === 200 && searchRes.json) {
      const hits = (searchRes.json.hits as Array<Record<string, unknown>> | undefined) ?? [];
      const foundInSearch = hits.some((h) => Number(h.id) === id);
      sdk.always(
        "meili_search_matches_docstore",
        foundInSearch,
        `id=${id}_token=${exp.token}_hits=${hits.length}`
      );
      if (!foundInSearch) {
        console.error(
          `DEFECT meili_search_matches_docstore id=${id} token=${exp.token} missing from search hits=${hits.length}`
        );
        await sdk.flush();
      } else {
        sdk.reachable("search_verified");
      }
    }
  }

  // 3. Verify clean monotonic doc never vanishes or rolls back
  if (allAckedMono.size > 0) {
    const ids = Array.from(allAckedMono.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = allAckedMono.get(id)!;
    const getRes = await req("GET", `/indexes/${INDEX}/documents/${id}`, undefined, 1000);
    if (getRes.ok && (getRes.status === 200 || getRes.status === 404)) {
      const exists = getRes.status === 200 && getRes.json !== null;
      sdk.always("meili_mono_never_vanishes", exists, `id=${id}_status=${getRes.status}`);
      if (!exists) {
        console.error(`DEFECT meili_mono_never_vanishes id=${id} status=${getRes.status}`);
        await sdk.flush();
      } else if (exp.clean) {
        const gotVer = Number(getRes.json?.ver ?? 0);
        const ok = gotVer >= exp.ackedVer;
        sdk.always("meili_mono_no_rollback", ok, `id=${id}_got=${gotVer}_exp=${exp.ackedVer}`);
        if (!ok) {
          console.error(
            `DEFECT meili_mono_no_rollback id=${id} got=${gotVer} < acked=${exp.ackedVer}`
          );
          await sdk.flush();
        }
      }
    }
  }

  // 4. Verify deleted clean slots never resurrect
  if (deletedSlots.size > 0) {
    const ids = Array.from(deletedSlots.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = deletedSlots.get(id)!;
    const getRes = await req("GET", `/indexes/${INDEX}/documents/${id}`, undefined, 1000);
    if (getRes.ok && (getRes.status === 200 || getRes.status === 404)) {
      const stillDeleted = getRes.status === 404;
      sdk.always("meili_delete_stays_deleted", stillDeleted, `id=${id}_status=${getRes.status}`);
      if (!stillDeleted) {
        console.error(`DEFECT meili_delete_stays_deleted id=${id} resurrected in docstore!`);
        await sdk.flush();
      }
    }
    const searchRes = await req("POST", `/indexes/${INDEX}/search`, { q: exp.token, limit: 5 }, 1000);
    if (searchRes.ok && searchRes.status === 200 && searchRes.json) {
      const hits = (searchRes.json.hits as Array<Record<string, unknown>> | undefined) ?? [];
      const notInSearch = !hits.some((h) => Number(h.id) === id);
      sdk.always("meili_deleted_not_in_search", notInSearch, `id=${id}_hits=${hits.length}`);
      if (!notInSearch) {
        console.error(`DEFECT meili_deleted_not_in_search id=${id} resurrected in search!`);
        await sdk.flush();
      }
    }
  }
}

const WORKLOAD_FEATURES = ["add_docs", "mono_update", "slot_lifecycle"] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.add_docs) weighted.push([35, () => opAddDocs(workerId)]);
    if (enabled.mono_update) weighted.push([23, () => opMonoUpdate(workerId)]);
    if (enabled.slot_lifecycle) weighted.push([18, () => opSlotLifecycle()]);
    weighted.push([24, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(12) + 4);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    add_docs: true,
    mono_update: true,
    slot_lifecycle: true,
  };
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 1,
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
      add_docs: {
        weight: 3,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opAddDocs(w);
          s.step += 1;
        },
      },
      mono_update: {
        weight: 2,
        apply: async (ctx, s) => {
          const w = ctx.drawInt(1, WORKER_COUNT);
          await opMonoUpdate(w);
          s.step += 1;
        },
      },
      slot_lifecycle: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opSlotLifecycle();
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
