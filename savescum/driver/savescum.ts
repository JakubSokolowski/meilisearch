import * as fs from "node:fs";

const DEFAULT_CHANNEL_PATH = "/dev/savescum";
const DEFAULT_URANDOM_PATH = "/dev/urandom";
const DEFAULT_BRIDGE_TIMEOUT_MS = 5000;
const MAX_TOKEN_LENGTH = 120;
const MAX_DETAIL_LENGTH = 512;
const MAX_DETAIL_DEPTH = 6;
const TRUNCATED_KEY = "_truncated";
const OMIT = Symbol("omit");

export type AssertionDetail = string | Record<string, unknown>;

export interface FetchResponseLike {
  readonly ok: boolean;
  readonly status: number;
  readonly body?: { cancel?: () => Promise<unknown> } | null;
}

export type FetchLike = (
  input: string,
  init: {
    method: string;
    headers: Record<string, string>;
    body: string;
    signal?: AbortSignal;
  }
) => Promise<FetchResponseLike>;

export interface SdkOptions {
  channelPath?: string | null;
  bridgeUrl?: string | null;
  bridgeTimeoutMs?: number;
  urandomPath?: string | null;
  createChannel?: boolean;
  fetchImpl?: FetchLike;
}

export interface SavescumSdk {
  isActive(): boolean;
  flush(): Promise<void>;
  close(): void;
  randomU32(): number;
  randomInt(maxExclusive: number): number;
  randomChoice<T>(items: readonly T[]): T;
  setupComplete(): void;
  always(id: string, ok: boolean, detail?: AssertionDetail): void;
  alwaysLte(id: string, left: number, right: number, detail?: AssertionDetail): void;
  alwaysGte(id: string, left: number, right: number, detail?: AssertionDetail): void;
  sometimes(id: string, ok: boolean): void;
  reachable(id: string): void;
  explore(id: string, key: string): void;
  maximize(id: string, value: number): void;
  minimize(id: string, value: number): void;
  cov(edge: string): void;
}

function tryOpen(path: string, flags: number): number | null {
  try {
    return fs.openSync(path, flags, 0o666);
  } catch {
    return null;
  }
}

function normalizeBridgeUrl(raw: string | null | undefined): string | null {
  if (!raw) {
    return null;
  }
  const trimmed = raw.trim().replace(/\/+$/, "");
  return trimmed.length > 0 ? trimmed : null;
}

function sanitizeToken(value: string): string {
  const cleaned = value
    .replace(/[^A-Za-z0-9_.:/-]+/g, "_")
    .replace(/^_+|_+$/g, "");
  if (cleaned.length === 0) {
    return "empty";
  }
  const truncated = cleaned.slice(0, MAX_TOKEN_LENGTH).replace(/_+$/g, "");
  return truncated.length > 0 ? truncated : "empty";
}

function compareLex(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function escapeJsonWhitespace(json: string): string {
  return json.replace(/[\s\u0085\u007f-\u009f]/g, (ch) =>
    `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`
  );
}

function encodeJson(value: unknown): string {
  return escapeJsonWhitespace(JSON.stringify(value));
}

function normalizeDetailValue(
  value: unknown,
  depth: number,
  seen: Set<object>
): unknown {
  if (value === undefined) {
    return OMIT;
  }
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      return String(value);
    }
    return Object.is(value, -0) ? 0 : value;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value !== "object") {
    return OMIT;
  }

  if (seen.has(value)) {
    return "[Circular]";
  }
  if (depth >= MAX_DETAIL_DEPTH) {
    return "[MaxDepth]";
  }

  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? "Invalid Date" : value.toISOString();
  }
  if (value instanceof RegExp) {
    return value.toString();
  }

  if (Array.isArray(value) || value instanceof Set) {
    seen.add(value);
    const out: unknown[] = [];
    for (const item of value) {
      const normalized = normalizeDetailValue(item, depth + 1, seen);
      out.push(normalized === OMIT ? null : normalized);
    }
    seen.delete(value);
    return out;
  }

  if (value instanceof Map) {
    seen.add(value);
    const entries: Array<[string, unknown]> = [];
    for (const [k, v] of value.entries()) {
      entries.push([String(k), v]);
    }
    entries.sort(([a], [b]) => compareLex(a, b));
    const out: Record<string, unknown> = {};
    for (const [k, v] of entries) {
      const normalized = normalizeDetailValue(v, depth + 1, seen);
      if (normalized !== OMIT) {
        out[k] = normalized;
      }
    }
    seen.delete(value);
    return out;
  }

  if (value instanceof Error) {
    const raw: Record<string, unknown> = {
      name: value.name,
      message: value.message,
    };
    for (const key of Object.keys(value)) {
      raw[key] = (value as unknown as Record<string, unknown>)[key];
    }
    return normalizeRecordEntries(value, raw, depth, seen, false);
  }

  const maybeToJson = (value as { toJSON?: unknown }).toJSON;
  if (typeof maybeToJson === "function") {
    seen.add(value);
    try {
      const converted = (maybeToJson as () => unknown).call(value);
      return normalizeDetailValue(converted, depth + 1, seen);
    } catch {
      return "[Unserializable]";
    } finally {
      seen.delete(value);
    }
  }

  return normalizeRecordEntries(value, value as Record<string, unknown>, depth, seen, true);
}

function normalizeRecordEntries(
  tracked: object,
  record: Record<string, unknown>,
  depth: number,
  seen: Set<object>,
  guardGetters: boolean
): Record<string, unknown> {
  seen.add(tracked);
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(record).sort(compareLex)) {
    let prop: unknown;
    if (guardGetters) {
      try {
        prop = record[key];
      } catch {
        prop = "[Unreadable]";
      }
    } else {
      prop = record[key];
    }
    const normalized = normalizeDetailValue(prop, depth + 1, seen);
    if (normalized !== OMIT) {
      out[key] = normalized;
    }
  }
  seen.delete(tracked);
  return out;
}

function truncateJsonString(raw: string, maxEncodedLen: number): string | null {
  if (maxEncodedLen < 5) {
    return null;
  }
  const chars = Array.from(raw);
  let lo = 0;
  let hi = chars.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >>> 1;
    const candidate = encodeJson(`${chars.slice(0, mid).join("")}...`);
    if (candidate.length <= maxEncodedLen) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  const result = encodeJson(`${chars.slice(0, lo).join("")}...`);
  return result.length <= maxEncodedLen ? result : null;
}

function serializeStructuredDetail(detail: Record<string, unknown>): string | null {
  const normalized = normalizeDetailValue(detail, 0, new Set());
  if (normalized === null || typeof normalized !== "object" || Array.isArray(normalized)) {
    return null;
  }
  const record = normalized as Record<string, unknown>;
  const keys = Object.keys(record);
  if (keys.length === 0) {
    return null;
  }

  const full = encodeJson(record);
  if (full.length <= MAX_DETAIL_LENGTH) {
    return full;
  }

  const kept = new Map<string, string>();
  kept.set(TRUNCATED_KEY, "true");
  let currentLen = 2 + encodeJson(TRUNCATED_KEY).length + 1 + 4;
  const skipped: string[] = [];

  for (const key of keys) {
    if (key === TRUNCATED_KEY) {
      continue;
    }
    const encKey = encodeJson(key);
    const encVal = encodeJson(record[key]);
    const delta = 1 + encKey.length + 1 + encVal.length;
    if (currentLen + delta <= MAX_DETAIL_LENGTH) {
      kept.set(key, encVal);
      currentLen += delta;
    } else {
      skipped.push(key);
    }
  }

  for (const key of skipped) {
    const val = record[key];
    if (typeof val !== "string") {
      continue;
    }
    const encKey = encodeJson(key);
    const overhead = 1 + encKey.length + 1;
    const availForVal = MAX_DETAIL_LENGTH - currentLen - overhead;
    if (availForVal < 12) {
      continue;
    }
    const truncatedVal = truncateJsonString(val, availForVal);
    if (truncatedVal !== null) {
      kept.set(key, truncatedVal);
      currentLen += overhead + truncatedVal.length;
    }
  }

  const sortedKeptKeys = Array.from(kept.keys()).sort(compareLex);
  const body = sortedKeptKeys
    .map((key) => `${encodeJson(key)}:${kept.get(key)}`)
    .join(",");
  return `{${body}}`;
}

function formatDetailSuffix(detail: AssertionDetail | undefined): string {
  if (detail === undefined || detail === null) {
    return "";
  }
  if (typeof detail === "string") {
    if (detail.trim().length === 0) {
      return "";
    }
    return ` detail=${sanitizeToken(detail)}`;
  }
  if (typeof detail === "object") {
    const serialized = serializeStructuredDetail(detail);
    return serialized === null ? "" : ` detail=${serialized}`;
  }
  return "";
}

export function createSdk(options: SdkOptions = {}): SavescumSdk {
  const envChannel = process.env.SAVESCUM_CHANNEL_PATH?.trim() || null;
  const resolvedChannelPath =
    options.channelPath === undefined
      ? (envChannel ?? DEFAULT_CHANNEL_PATH)
      : options.channelPath;
  const shouldCreateChannel =
    options.createChannel ??
    (options.channelPath !== undefined
      ? options.channelPath !== null && options.channelPath !== DEFAULT_CHANNEL_PATH
      : envChannel !== null);
  const channelFlags = shouldCreateChannel
    ? fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND
    : fs.constants.O_WRONLY;

  let channelFd =
    resolvedChannelPath !== null ? tryOpen(resolvedChannelPath, channelFlags) : null;

  const bridgeUrl =
    options.bridgeUrl === undefined
      ? normalizeBridgeUrl(process.env.SAVESCUM_BRIDGE_URL)
      : normalizeBridgeUrl(options.bridgeUrl);
  const bridgeTimeoutMs =
    typeof options.bridgeTimeoutMs === "number" &&
    Number.isFinite(options.bridgeTimeoutMs) &&
    options.bridgeTimeoutMs > 0
      ? Math.trunc(options.bridgeTimeoutMs)
      : DEFAULT_BRIDGE_TIMEOUT_MS;

  const resolvedUrandomPath =
    options.urandomPath === undefined ? DEFAULT_URANDOM_PATH : options.urandomPath;
  let urandomFd =
    resolvedUrandomPath !== null
      ? tryOpen(resolvedUrandomPath, fs.constants.O_RDONLY)
      : null;

  const fetchFn: FetchLike | null =
    options.fetchImpl ??
    (typeof globalThis.fetch === "function"
      ? (input, init) => (globalThis.fetch as unknown as FetchLike)(input, init)
      : null);

  const randBuf = Buffer.allocUnsafe(4);
  let pendingBridge: Promise<void> = Promise.resolve();

  const seenReachable = new Set<string>();
  const seenExplore = new Set<string>();
  const seenCov = new Set<string>();
  const seenAlwaysOk = new Set<string>();
  const seenSometimes = new Set<string>();
  const localMaxima = new Map<string, number>();
  const localMinima = new Map<string, number>();
  const localLteMargin = new Map<string, number>();
  const localGteMargin = new Map<string, number>();

  function isActive(): boolean {
    return channelFd !== null || bridgeUrl !== null;
  }

  function writeChannelSync(line: string): void {
    if (channelFd === null) {
      return;
    }
    try {
      fs.writeSync(channelFd, `${line}\n`);
    } catch {
      // Never crash the program under test if the channel disappears.
    }
  }

  function postToBridge(line: string): void {
    if (!bridgeUrl) {
      return;
    }
    if (!fetchFn) {
      writeChannelSync(line);
      return;
    }
    const url = `${bridgeUrl}/sdk`;
    pendingBridge = pendingBridge
      .then(async () => {
        try {
          const signal =
            typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function"
              ? AbortSignal.timeout(bridgeTimeoutMs)
              : undefined;
          const response = await fetchFn(url, {
            method: "POST",
            headers: { "content-type": "text/plain" },
            body: `${line}\n`,
            ...(signal ? { signal } : {}),
          });
          if (response.body && typeof response.body.cancel === "function") {
            await response.body.cancel().catch(() => {});
          }
          if (!response.ok) {
            throw new Error(`bridge returned HTTP ${response.status}`);
          }
        } catch {
          writeChannelSync(line);
        }
      })
      .catch(() => {});
  }

  function emitLine(line: string, preferBridge = false): void {
    if (preferBridge && bridgeUrl) {
      postToBridge(line);
      return;
    }
    if (channelFd !== null) {
      writeChannelSync(line);
      return;
    }
    if (bridgeUrl) {
      postToBridge(line);
    }
  }

  async function flush(): Promise<void> {
    await pendingBridge;
  }

  function close(): void {
    if (channelFd !== null) {
      try {
        fs.closeSync(channelFd);
      } catch {
        // Ignore already-closed descriptors.
      }
      channelFd = null;
    }
    if (urandomFd !== null) {
      try {
        fs.closeSync(urandomFd);
      } catch {
        // Ignore already-closed descriptors.
      }
      urandomFd = null;
    }
  }

  function randomU32(): number {
    if (urandomFd !== null) {
      let offset = 0;
      try {
        while (offset < 4) {
          const n = fs.readSync(urandomFd, randBuf, offset, 4 - offset, null);
          if (n <= 0) {
            break;
          }
          offset += n;
        }
      } catch {
        offset = 0;
      }
      if (offset === 4) {
        return randBuf.readUInt32LE(0);
      }
    }
    return Math.floor(Math.random() * 0x1_0000_0000) >>> 0;
  }

  function randomInt(maxExclusive: number): number {
    const bound = Math.trunc(maxExclusive);
    if (!(bound > 1)) {
      return 0;
    }
    return randomU32() % bound;
  }

  function randomChoice<T>(items: readonly T[]): T {
    if (items.length === 0) {
      throw new RangeError("randomChoice requires a non-empty array");
    }
    return items[randomInt(items.length)] as T;
  }

  function setupComplete(): void {
    if (!isActive()) {
      return;
    }
    emitLine("sdk setup_complete", true);
  }

  function always(id: string, ok: boolean, detail?: AssertionDetail): void {
    if (!isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    if (!ok) {
      emitLine(`sdk always id=${cleanId} ok=false${formatDetailSuffix(detail)}`, true);
      return;
    }
    if (!seenAlwaysOk.has(cleanId)) {
      seenAlwaysOk.add(cleanId);
      emitLine(`sdk always id=${cleanId} ok=true`);
    }
  }

  function emitBoundAssertion(
    kind: "always_lte" | "always_gte",
    id: string,
    left: number,
    right: number,
    margins: Map<string, number>,
    detail?: AssertionDetail
  ): void {
    if (!isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    if (!Number.isFinite(left) || !Number.isFinite(right)) {
      const nonFiniteDetail =
        detail === undefined ? `non_finite_left=${left}_right=${right}` : detail;
      emitLine(`sdk always id=${cleanId} ok=false${formatDetailSuffix(nonFiniteDetail)}`, true);
      return;
    }
    const lhs = Math.trunc(left);
    const rhs = Math.trunc(right);
    const violated = kind === "always_lte" ? lhs > rhs : lhs < rhs;
    if (violated) {
      emitLine(
        `sdk ${kind} id=${cleanId} left=${lhs} right=${rhs}${formatDetailSuffix(detail)}`,
        true
      );
      return;
    }
    const margin = kind === "always_lte" ? lhs - rhs : rhs - lhs;
    const prev = margins.get(cleanId);
    if (prev === undefined || margin > prev) {
      margins.set(cleanId, margin);
      emitLine(`sdk ${kind} id=${cleanId} left=${lhs} right=${rhs}`);
    }
  }

  function alwaysLte(id: string, left: number, right: number, detail?: AssertionDetail): void {
    emitBoundAssertion("always_lte", id, left, right, localLteMargin, detail);
  }

  function alwaysGte(id: string, left: number, right: number, detail?: AssertionDetail): void {
    emitBoundAssertion("always_gte", id, left, right, localGteMargin, detail);
  }

  function sometimes(id: string, ok: boolean): void {
    if (!isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const key = `${cleanId}:${ok ? "1" : "0"}`;
    if (!seenSometimes.has(key)) {
      seenSometimes.add(key);
      emitLine(`sdk sometimes id=${cleanId} ok=${ok ? "true" : "false"}`);
    }
  }

  function reachable(id: string): void {
    if (!isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    if (!seenReachable.has(cleanId)) {
      seenReachable.add(cleanId);
      emitLine(`sdk reachable id=${cleanId}`);
    }
  }

  function explore(id: string, key: string): void {
    if (!isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const cleanKey = sanitizeToken(key);
    const composite = `${cleanId}=${cleanKey}`;
    if (!seenExplore.has(composite)) {
      seenExplore.add(composite);
      emitLine(`sdk explore id=${cleanId} key=${cleanKey}`);
    }
  }

  function maximize(id: string, value: number): void {
    if (!isActive() || !Number.isFinite(value)) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const intVal = Math.trunc(value);
    const prev = localMaxima.get(cleanId);
    if (prev === undefined || intVal > prev) {
      localMaxima.set(cleanId, intVal);
      emitLine(`sdk maximize id=${cleanId} value=${intVal}`);
    }
  }

  function minimize(id: string, value: number): void {
    if (!isActive() || !Number.isFinite(value)) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const intVal = Math.trunc(value);
    const prev = localMinima.get(cleanId);
    if (prev === undefined || intVal < prev) {
      localMinima.set(cleanId, intVal);
      emitLine(`sdk minimize id=${cleanId} value=${intVal}`);
    }
  }

  function cov(edge: string): void {
    if (!isActive()) {
      return;
    }
    const cleanEdge = sanitizeToken(edge);
    if (!seenCov.has(cleanEdge)) {
      seenCov.add(cleanEdge);
      emitLine(`sdk cov edge=${cleanEdge}`);
    }
  }

  return {
    isActive,
    flush,
    close,
    randomU32,
    randomInt,
    randomChoice,
    setupComplete,
    always,
    alwaysLte,
    alwaysGte,
    sometimes,
    reachable,
    explore,
    maximize,
    minimize,
    cov,
  };
}

const defaultSdk = createSdk();

export function isActive(): boolean {
  return defaultSdk.isActive();
}

export async function flush(): Promise<void> {
  await defaultSdk.flush();
}

export function close(): void {
  defaultSdk.close();
}

export function randomU32(): number {
  return defaultSdk.randomU32();
}

export function randomInt(maxExclusive: number): number {
  return defaultSdk.randomInt(maxExclusive);
}

export function randomChoice<T>(items: readonly T[]): T {
  return defaultSdk.randomChoice(items);
}

export function setupComplete(): void {
  defaultSdk.setupComplete();
}

export function always(id: string, ok: boolean, detail?: AssertionDetail): void {
  defaultSdk.always(id, ok, detail);
}

export function alwaysLte(
  id: string,
  left: number,
  right: number,
  detail?: AssertionDetail
): void {
  defaultSdk.alwaysLte(id, left, right, detail);
}

export function alwaysGte(
  id: string,
  left: number,
  right: number,
  detail?: AssertionDetail
): void {
  defaultSdk.alwaysGte(id, left, right, detail);
}

export function sometimes(id: string, ok: boolean): void {
  defaultSdk.sometimes(id, ok);
}

export function reachable(id: string): void {
  defaultSdk.reachable(id);
}

export function explore(id: string, key: string): void {
  defaultSdk.explore(id, key);
}

export function maximize(id: string, value: number): void {
  defaultSdk.maximize(id, value);
}

export function minimize(id: string, value: number): void {
  defaultSdk.minimize(id, value);
}

export function cov(edge: string): void {
  defaultSdk.cov(edge);
}
