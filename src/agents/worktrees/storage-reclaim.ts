import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import type { OpenClawConfig } from "../../config/config.js";
import { localWorkspaceProjectionRoot } from "../../gateway/worker-environments/local-workspace-paths.js";
import { hasErrnoCode, isMissingPathError } from "../../infra/errors.js";
import { readKernelCounter, resolveBtrfsSysfsDirectory } from "../../infra/host-io-pressure.js";
import { lstatIfExists } from "../../infra/path-existence.js";
import { createSubsystemLogger } from "../../logging/subsystem.js";
import { withWorktreeAllocationLease } from "./allocation.js";
import { nativeWorktreeFilesystem } from "./filesystem-native.js";
import { worktreePathExists } from "./git.js";
import {
  createOrphanPathProtection,
  defaultWorktreeRootKey,
  retiredCheckoutName,
  retiredCheckoutProtectionReason,
  retiredCheckoutRecordId,
  worktreePathKey,
} from "./orphan-paths.js";
import { readPendingWorktrees } from "./pending-slots.js";
import { captureWorktreeRegistryReadGuard, readRegistryWorktrees } from "./registry-read.js";
import { worktreeGcRevision } from "./registry-read.kernel.js";
import { RetiredCheckoutInUseError } from "./removal-errors.js";
import {
  deleteRetiredCheckout,
  isRetiredCheckoutDeletionPending,
  markDeleting,
  prepareRetiredCheckout,
  runRetiredCheckoutDeletion,
} from "./retired-checkout-delete.js";
import { isRetiredCheckoutName } from "./retired-worktree-cleanup-contract.js";
import { captureWorktreeRunEndContext } from "./run-end-lifecycle.js";
import { reclaimRetiredWorktreeTemplate, WORKTREE_TEMPLATE_DIRECTORY } from "./template-cache.js";
import { listTemplatesAsync } from "./template-registry-async.js";
import type { WorktreeTemplateRecord } from "./template-registry.js";
import type { WorktreeMutationGuard } from "./types.js";

const log = createSubsystemLogger("agents/worktrees");

const STORAGE_RECLAIM_HIGH_WATER = 256;
export const STORAGE_RECLAIM_INTERVAL_MS = 5_000;
export const STORAGE_RECLAIM_PRESSURE_INTERVAL_MS = 30_000;
const INVENTORY_TTL_MS = 60_000;
const NOT_READY_RETRY_MS = 60_000;
const BUSY_RETRY_MS = 5 * 60_000;
const FAILURE_RETRY_MS = 30 * 60_000;
const RATE_WINDOW_MS = 60 * 60_000;
const HIGH_WATER_WARNING_MS = 60 * 60_000;
const ATTEMPTS_PER_STEP = 8;
const MISSING_ROWS_PER_STEP = 32;
const PAYMENT_TIMEOUT_MS = 15_000;

type QueuedTree =
  | { kind: "checkout"; path: string; customParent?: string; queuedAt: number; subvolume: boolean }
  | { kind: "projection"; path: string; queuedAt: number; subvolume: boolean }
  | { kind: "template"; record: WorktreeTemplateRecord; queuedAt: number; subvolume: boolean };

type ReclaimOutcome =
  | { kind: "reclaimed" }
  | { kind: "gone" }
  | { kind: "wait"; reason: string; retryMs: number; deferred?: true; preserved?: string }
  | {
      kind: "failed";
      error: unknown;
      retryMs: number;
      identity?: { dev: number; ino: number };
      unclaimed?: true;
    }
  | { kind: "paused"; error: unknown };

export type StorageReclaimFilesystem = {
  filesystem: string;
  depth: number;
  subvolumes: number;
  oldestQueuedAt?: number;
  reclaimedLastHour: number;
  metadataBytesUsed?: number;
  aboveHighWaterSince?: number;
};

export type StorageReclaimReport = {
  onDeferred?: (reason: string, target: string, preserved?: string) => void;
  onFailure?: (error: unknown, target: string, stage: "orphans" | "templates") => void;
};

type ReclaimGuard = Pick<WorktreeMutationGuard, "signal" | "commitGuard"> & {
  retryDeferred?: boolean;
};

type FilesystemQueue = {
  trees: QueuedTree[];
  sysfs?: string;
  aboveHighWaterSince?: number;
  warned?: boolean;
};

const reclaimedAt = new Map<string, number[]>();
const filesystemChains = new Map<string, Promise<void>>();
let queuedGeneration = 0;

const filesystemsInUse = new Map<string, number>();

function serializeFilesystem<T>(filesystem: string, run: () => Promise<T>): Promise<T> {
  filesystemsInUse.set(filesystem, (filesystemsInUse.get(filesystem) ?? 0) + 1);
  const next = (filesystemChains.get(filesystem) ?? Promise.resolve()).then(run).finally(() => {
    const count = filesystemsInUse.get(filesystem) ?? 0;
    if (count <= 1) {
      filesystemsInUse.delete(filesystem);
    } else {
      filesystemsInUse.set(filesystem, count - 1);
    }
  });
  filesystemChains.set(
    filesystem,
    next.then(
      () => {},
      () => {},
    ),
  );
  return next;
}

export function notifyStorageReclaimQueued(): void {
  queuedGeneration += 1;
}

export async function reclaimRemovedCheckout(
  retired: string,
  env: NodeJS.ProcessEnv,
): Promise<void> {
  const done = markDeleting(worktreePathKey(retired));
  try {
    await prepareRetiredCheckout(retired, env);
    const filesystem = await resolveFilesystem(path.dirname(retired));
    void serializeFilesystem(filesystem.id, async () => {
      await runRetiredCheckoutDeletion(retired);
      recordReclaimed(filesystem.id);
    })
      .catch((error: unknown) => {
        log.warn(`Retired checkout cleanup deferred at ${retired}: ${String(error)}`);
      })
      .finally(done);
  } catch (error) {
    done();
    log.warn(`Retired checkout cleanup deferred at ${retired}: ${String(error)}`);
  }
}

function recordReclaimed(filesystem: string, now = Date.now()): void {
  const times = reclaimedAt.get(filesystem) ?? [];
  times.push(now);
  reclaimedAt.set(filesystem, pruneRate(times, now));
}

function reclaimedLastHour(filesystem: string, now: number): number {
  const times = pruneRate(reclaimedAt.get(filesystem) ?? [], now);
  reclaimedAt.set(filesystem, times);
  return times.length;
}

async function resolveFilesystem(directory: string): Promise<{ id: string; sysfs?: string }> {
  const sysfs =
    process.platform === "linux" ? await resolveBtrfsSysfsDirectory(directory) : undefined;
  if (sysfs) {
    return { id: `btrfs:${path.basename(sysfs)}`, sysfs };
  }
  return { id: `dev:${(await fs.stat(directory)).dev}` };
}

export class StorageReclaimQueue {
  private readonly filesystems = new Map<string, FilesystemQueue>();
  private readonly directoryFilesystems = new Map<string, { id: string; sysfs?: string }>();
  private readonly retryAt = new Map<
    string,
    { at: number; failure?: { error: unknown; identity?: { dev: number; ino: number } } }
  >();
  private inventoryErrors: { directory: string; error: unknown }[] = [];
  private missingTemplates: WorktreeTemplateRecord[] = [];
  private scannedAt?: number;
  private scannedGeneration = -1;
  private scanning?: Promise<void>;

  constructor(
    private readonly env: NodeJS.ProcessEnv,
    private readonly getConfig?: () => OpenClawConfig,
  ) {}

  async status(now = Date.now()): Promise<StorageReclaimFilesystem[]> {
    const statuses: StorageReclaimFilesystem[] = [];
    for (const [filesystem, queue] of this.filesystems) {
      const metadata = queue.sysfs
        ? Number(await readKernelCounter(`${queue.sysfs}/allocation/metadata/bytes_used`))
        : Number.NaN;
      statuses.push({
        filesystem,
        depth: queue.trees.length,
        subvolumes: queue.trees.filter((tree) => tree.subvolume).length,
        ...(queue.trees.length
          ? { oldestQueuedAt: Math.min(...queue.trees.map((tree) => tree.queuedAt)) }
          : {}),
        reclaimedLastHour: reclaimedLastHour(filesystem, now),
        ...(Number.isFinite(metadata) && metadata > 0 ? { metadataBytesUsed: metadata } : {}),
        ...(queue.aboveHighWaterSince === undefined
          ? {}
          : { aboveHighWaterSince: queue.aboveHighWaterSince }),
      });
    }
    return statuses;
  }

  async refresh(guard: ReclaimGuard, force = false): Promise<void> {
    if (
      !force &&
      this.scannedGeneration === queuedGeneration &&
      this.scannedAt !== undefined &&
      Date.now() - this.scannedAt < INVENTORY_TTL_MS
    ) {
      return;
    }
    this.scanning ??= this.scan(guard).finally(() => {
      this.scanning = undefined;
    });
    await this.scanning;
  }

  private async filesystemOf(directory: string): Promise<{ id: string; sysfs?: string }> {
    const key = worktreePathKey(directory);
    let resolved = this.directoryFilesystems.get(key);
    if (!resolved) {
      resolved = await resolveFilesystem(directory);
      this.directoryFilesystems.set(key, resolved);
    }
    return resolved;
  }

  private async scan(guard: ReclaimGuard): Promise<void> {
    const now = Date.now();
    const generation = queuedGeneration;
    const found = new Map<string, { sysfs?: string; trees: QueuedTree[] }>();
    const inventoryErrors: { directory: string; error: unknown }[] = [];
    const add = async (directory: string, tree: QueuedTree) => {
      const filesystem = await this.filesystemOf(directory);
      const entry = found.get(filesystem.id) ?? { sysfs: filesystem.sysfs, trees: [] };
      entry.trees.push(tree);
      found.set(filesystem.id, entry);
    };
    const defaultRoot = await defaultWorktreeRootKey(this.env).catch(() => undefined);
    const records = await readRegistryWorktrees(this.env);
    guard.signal?.throwIfAborted();
    const parents = new Map<string, string | undefined>();
    if (defaultRoot) {
      for (const entry of await readDirectory(defaultRoot, inventoryErrors)) {
        if (entry.isDirectory() && entry.name !== WORKTREE_TEMPLATE_DIRECTORY) {
          parents.set(path.join(defaultRoot, entry.name), undefined);
        }
      }
    }
    for (const record of records) {
      if (record.removedAt === undefined) {
        continue;
      }
      const parent = worktreePathKey(path.dirname(record.path));
      if (path.dirname(parent) !== defaultRoot && !parents.has(parent)) {
        parents.set(parent, parent);
      }
    }
    for (const [parent, customParent] of parents) {
      for (const entry of await readDirectory(parent, inventoryErrors)) {
        if (!entry.isDirectory() || !isRetiredCheckoutName(entry.name)) {
          continue;
        }
        if (customParent !== undefined && !retiredCheckoutRecordId(entry.name)) {
          continue;
        }
        const target = path.join(parent, entry.name);
        const stat = await inspectQueued(target, inventoryErrors);
        if (stat?.isDirectory()) {
          await add(parent, {
            kind: "checkout",
            path: target,
            customParent,
            queuedAt: stat.ctimeMs,
            subvolume: stat.ino === 256,
          });
        }
      }
    }
    const projections = await localWorkspaceProjectionRoot(this.env).catch(() => undefined);
    for (const entry of projections ? await readDirectory(projections, inventoryErrors) : []) {
      if (entry.isDirectory() && isRetiredCheckoutName(entry.name)) {
        const target = path.join(projections!, entry.name);
        const stat = await inspectQueued(target, inventoryErrors);
        if (stat?.isDirectory()) {
          await add(projections!, {
            kind: "projection",
            path: target,
            queuedAt: stat.ctimeMs,
            subvolume: stat.ino === 256,
          });
        }
      }
    }
    const missingTemplates: WorktreeTemplateRecord[] = [];
    const assertCurrent = () => {
      guard.signal?.throwIfAborted();
      guard.commitGuard?.();
    };
    for (const record of await listTemplatesAsync(this.env, assertCurrent)) {
      if (!record.cacheKey.startsWith("retired:")) {
        continue;
      }
      const stat = await lstatIfExists(record.path).catch(() => undefined);
      if (!stat) {
        missingTemplates.push(record);
        continue;
      }
      const parent = path.dirname(record.path);
      if (await lstatIfExists(parent).catch(() => undefined)) {
        await add(parent, {
          kind: "template",
          record,
          queuedAt: record.lastUsedAt,
          subvolume: stat.ino === 256,
        });
      }
    }
    for (const [id, queue] of this.filesystems) {
      if (!found.has(id)) {
        queue.trees = [];
      }
    }
    for (const [id, { sysfs, trees }] of found) {
      trees.sort((left, right) => left.queuedAt - right.queuedAt);
      const queue = this.filesystems.get(id) ?? { trees };
      queue.trees = trees;
      queue.sysfs = sysfs;
      this.filesystems.set(id, queue);
    }
    this.missingTemplates = missingTemplates;
    this.inventoryErrors = inventoryErrors;
    for (const [key, retry] of this.retryAt) {
      if (retry.at <= performance.now()) {
        this.retryAt.delete(key);
      }
    }
    for (const [id, queue] of this.filesystems) {
      if (queue.trees.length <= STORAGE_RECLAIM_HIGH_WATER) {
        queue.aboveHighWaterSince = undefined;
        queue.warned = false;
        continue;
      }
      queue.aboveHighWaterSince ??= now;
      if (!queue.warned && now - queue.aboveHighWaterSince >= HIGH_WATER_WARNING_MS) {
        queue.warned = true;
        log.warn(
          `Managed tree reclamation queue on ${id} has held more than ${STORAGE_RECLAIM_HIGH_WATER} entries for over an hour (${queue.trees.length} queued)`,
        );
      }
    }
    this.scannedAt = Date.now();
    this.scannedGeneration = generation;
  }

  async step(guard: ReclaimGuard, report: StorageReclaimReport = {}): Promise<number> {
    await this.refresh(guard);
    this.reportInventoryErrors(report);
    await this.reclaimMissingTemplates(guard, report, MISSING_ROWS_PER_STEP);
    const results = await Promise.all(
      [...this.filesystems.keys()].map((id) =>
        this.reclaim(id, guard, report, { mode: "step", limit: 1 }),
      ),
    );
    return results.reduce((total, result) => total + result.trees, 0);
  }

  private reportInventoryErrors(report: StorageReclaimReport): void {
    for (const { directory, error } of this.inventoryErrors) {
      report.onFailure?.(error, directory, "orphans");
    }
  }

  async drain(guard: ReclaimGuard, report: StorageReclaimReport = {}): Promise<number> {
    await this.refresh(guard, true);
    this.reportInventoryErrors(report);
    await this.reclaimMissingTemplates(guard, report, Number.POSITIVE_INFINITY);
    const results = await Promise.all(
      [...this.filesystems.keys()].map((id) =>
        this.reclaim(id, guard, report, { mode: "drain", limit: Number.POSITIVE_INFINITY }),
      ),
    );
    return results.reduce((total, result) => total + result.checkouts, 0);
  }

  async payForCreation(destination: string, signal?: AbortSignal): Promise<boolean> {
    try {
      const timeout = AbortSignal.timeout(PAYMENT_TIMEOUT_MS);
      const guard = { signal: signal ? AbortSignal.any([signal, timeout]) : timeout };
      const refreshed = this.refresh({}).then(
        () => true,
        (error: unknown) => {
          log.warn(`Managed tree reclamation inventory failed: ${String(error)}`);
          return false;
        },
      );
      if (!(await untilAborted(refreshed, guard.signal))) {
        signal?.throwIfAborted();
        return false;
      }
      const filesystem = await this.filesystemOf(await existingAncestor(destination));
      const queue = this.filesystems.get(filesystem.id);
      if (!queue || queue.trees.length <= STORAGE_RECLAIM_HIGH_WATER) {
        return false;
      }
      const result = await this.reclaim(filesystem.id, guard, {}, { mode: "payment", limit: 1 });
      return result.trees > 0;
    } catch (error) {
      signal?.throwIfAborted();
      log.warn(`Managed tree creation could not pay one reclamation: ${String(error)}`);
      return false;
    }
  }

  private async reclaimMissingTemplates(
    guard: ReclaimGuard,
    report: StorageReclaimReport,
    limit: number,
  ): Promise<void> {
    let attempts = 0;
    const drain = limit === Number.POSITIVE_INFINITY;
    for (const record of this.missingTemplates.slice()) {
      if (attempts >= limit) {
        break;
      }
      guard.signal?.throwIfAborted();
      guard.commitGuard?.();
      const key = `template:${record.id}`;
      const retry = this.retryAt.get(key);
      if (
        retry &&
        retry.at > performance.now() &&
        (!drain || (retry.failure && !guard.retryDeferred))
      ) {
        if (drain && retry.failure) {
          report.onFailure?.(retry.failure.error, record.id, "templates");
        }
        continue;
      }
      attempts++;
      const outcome = await this.reclaimTemplate(record, guard);
      if (outcome.kind === "wait" || outcome.kind === "failed") {
        this.retryAt.set(key, {
          at: performance.now() + outcome.retryMs,
          ...(outcome.kind === "failed" ? { failure: { error: outcome.error } } : {}),
        });
        if (outcome.kind === "failed") {
          report.onFailure?.(outcome.error, record.id, "templates");
        }
        continue;
      }
      this.missingTemplates.splice(this.missingTemplates.indexOf(record), 1);
      this.retryAt.delete(key);
    }
  }

  private reclaim(
    id: string,
    guard: ReclaimGuard,
    report: StorageReclaimReport,
    { mode, limit }: { mode: "step" | "drain" | "payment"; limit: number },
  ): Promise<{ trees: number; checkouts: number }> {
    const queue = this.filesystems.get(id);
    const result = { trees: 0, checkouts: 0 };
    if (!queue || (mode !== "drain" && filesystemsInUse.has(id))) {
      return Promise.resolve(result);
    }
    return serializeFilesystem(id, async () => {
      let attempts =
        mode === "drain" ? Number.POSITIVE_INFINITY : mode === "step" ? ATTEMPTS_PER_STEP : 1;
      for (const tree of queue.trees.slice()) {
        if (result.trees >= limit || attempts <= 0) {
          break;
        }
        guard.signal?.throwIfAborted();
        guard.commitGuard?.();
        const key = treeKey(tree);
        const stage = tree.kind === "template" ? "templates" : "orphans";
        if (
          isRetiredCheckoutDeletionPending(key) ||
          (await this.waiting(tree, mode, guard, report))
        ) {
          continue;
        }
        attempts--;
        const outcome =
          tree.kind === "checkout"
            ? await this.reclaimCheckout(tree, guard)
            : tree.kind === "projection"
              ? await reclaimProjection(tree.path, guard)
              : await this.reclaimTemplate(tree.record, guard);
        if (outcome.kind === "paused") {
          guard.signal?.throwIfAborted();
          log.warn(`Managed tree reclamation paused: ${String(outcome.error)}`);
          report.onFailure?.(outcome.error, key, stage);
          break;
        }
        if (outcome.kind === "wait") {
          this.retryAt.set(treeKey(tree), { at: performance.now() + outcome.retryMs });
          if (outcome.deferred) {
            report.onDeferred?.(outcome.reason, treeKey(tree), outcome.preserved);
          }
          continue;
        }
        if (outcome.kind === "failed") {
          guard.signal?.throwIfAborted();
          const target = treeKey(tree);
          this.retryAt.set(target, {
            at: performance.now() + outcome.retryMs,
            ...(outcome.unclaimed
              ? {}
              : {
                  failure: {
                    error: outcome.error,
                    ...(outcome.identity ? { identity: outcome.identity } : {}),
                  },
                }),
          });
          log.warn(`Managed tree reclamation deferred for ${target}: ${String(outcome.error)}`);
          report.onFailure?.(outcome.error, target, stage);
          continue;
        }
        const settled = new Set([key, treeKey(tree)]);
        const index = queue.trees.findIndex((queued) => settled.has(treeKey(queued)));
        if (index >= 0) {
          queue.trees.splice(index, 1);
        }
        this.retryAt.delete(key);
        this.retryAt.delete(treeKey(tree));
        if (outcome.kind === "reclaimed") {
          result.trees += 1;
          result.checkouts += tree.kind === "checkout" ? 1 : 0;
          recordReclaimed(id);
        }
      }
      return result;
    });
  }

  private async waiting(
    tree: QueuedTree,
    mode: "step" | "drain" | "payment",
    guard: ReclaimGuard,
    report: StorageReclaimReport,
  ): Promise<boolean> {
    const key = treeKey(tree);
    const retry = this.retryAt.get(key);
    if (!retry || retry.at <= performance.now()) {
      return false;
    }
    if (mode === "drain" && (!retry.failure || guard.retryDeferred)) {
      return false;
    }
    if (retry.failure) {
      const identity = retry.failure.identity;
      if (identity && tree.kind !== "template") {
        const current = await lstatIfExists(tree.path).catch(() => undefined);
        if (current?.dev !== identity.dev || current.ino !== identity.ino) {
          this.retryAt.delete(key);
          return false;
        }
      }
      if (mode === "drain") {
        report.onFailure?.(
          retry.failure.error,
          key,
          tree.kind === "template" ? "templates" : "orphans",
        );
      }
    }
    return true;
  }

  private async reclaimTemplate(
    record: WorktreeTemplateRecord,
    guard: ReclaimGuard,
  ): Promise<ReclaimOutcome> {
    try {
      const removed = await reclaimRetiredWorktreeTemplate(this.env, record, {
        signal: guard.signal,
        commitGuard: () => {
          guard.signal?.throwIfAborted();
          guard.commitGuard?.();
        },
      });
      return removed
        ? { kind: "reclaimed" }
        : { kind: "wait", reason: "template readers", retryMs: NOT_READY_RETRY_MS };
    } catch (error) {
      guard.signal?.throwIfAborted();
      return { kind: "failed", error, retryMs: FAILURE_RETRY_MS };
    }
  }

  private async reclaimCheckout(
    tree: Extract<QueuedTree, { kind: "checkout" }>,
    guard: ReclaimGuard,
  ): Promise<ReclaimOutcome> {
    const env = this.env;
    const candidate = tree.path;
    const { customParent } = tree;
    const custom = customParent !== undefined;
    const fingerprintPath = path.dirname(candidate);
    const recordId = retiredCheckoutRecordId(path.basename(candidate));
    const assertCurrent = () => {
      guard.signal?.throwIfAborted();
      guard.commitGuard?.();
    };
    let removalAttempted = false;
    let identity: { dev: number; ino: number } | undefined;
    try {
      const defaultRoot = await defaultWorktreeRootKey(env).catch(() => undefined);
      const configuredRoot = this.getConfig?.().worktreeRoot;
      const protection = createOrphanPathProtection(env, defaultRoot, configuredRoot);
      const pending = await readPendingWorktrees(env);
      const records = await readRegistryWorktrees(env);
      const byId = await protection.refresh(
        records,
        pending.map(({ record }) => record),
      );
      if (!byId) {
        return wait("registered path could not be resolved", BUSY_RETRY_MS);
      }
      if (custom && !protection.customRoots.has(path.dirname(fingerprintPath))) {
        return wait("custom root is no longer registered", BUSY_RETRY_MS);
      }
      const retirement = recordId === undefined ? undefined : byId.get(recordId);
      if (!custom && recordId !== undefined && !retirement) {
        return {
          kind: "wait",
          reason:
            "Retired checkout has no matching worktree record; inspect the preserved directory",
          retryMs: BUSY_RETRY_MS,
          deferred: true,
          preserved: candidate,
        };
      }
      if (recordId !== undefined && retirement?.removedAt === undefined) {
        return wait("worktree removal not yet recorded", NOT_READY_RETRY_MS);
      }
      if (
        (retirement?.gcProtection && !guard.retryDeferred) ||
        (custom &&
          (!retirement || worktreePathKey(path.dirname(retirement.path)) !== fingerprintPath))
      ) {
        return wait("registry protection", BUSY_RETRY_MS);
      }
      if (
        (await protection.protects(fingerprintPath, customParent)) ||
        (await worktreePathExists(path.join(fingerprintPath, ".git"))) ||
        (await protection.protects(candidate, customParent)) ||
        (!retirement && (await worktreePathExists(path.join(candidate, ".git"))))
      ) {
        return wait("protected path or Git marker", BUSY_RETRY_MS);
      }
      const source = await lstatIfExists(candidate, "ENOENT");
      if (!source) {
        return { kind: "gone" };
      }
      identity = { dev: source.dev, ino: source.ino };
      let protectionReason: string | undefined;
      const claimed = await withWorktreeAllocationLease({ ...guard, env }, async (allocation) => {
        const context = captureWorktreeRunEndContext(env);
        const acceptPaths = captureWorktreeRegistryReadGuard(context, "lifecycle");
        const acceptRecord =
          retirement && captureWorktreeRegistryReadGuard(context, "record", retirement);
        const slots = await readPendingWorktrees(env);
        const current = await readRegistryWorktrees(env);
        const assertPathsCurrent = acceptPaths(undefined);
        const assertRecordCurrent = acceptRecord?.(retirement);
        const owners = await protection.refresh(
          current,
          slots.map(({ record }) => record),
        );
        if (!owners) {
          return undefined;
        }
        if (retirement) {
          const latest = owners.get(retirement.id);
          if (
            !latest ||
            latest.gcProtection !== retirement.gcProtection ||
            worktreeGcRevision(latest) !== worktreeGcRevision(retirement)
          ) {
            return undefined;
          }
        }
        if (
          isRetiredCheckoutDeletionPending(candidate) ||
          (await protection.protects(fingerprintPath, customParent)) ||
          (await protection.protects(candidate, customParent))
        ) {
          return undefined;
        }
        const stat = await lstatIfExists(candidate, "ENOENT");
        if (!stat) {
          return null;
        }
        if (!stat.isDirectory() || stat.dev !== source.dev || stat.ino !== source.ino) {
          throw new Error("Retired checkout root changed during planning; directory preserved");
        }
        if (retirement) {
          protectionReason = await retiredCheckoutProtectionReason(candidate, retirement, custom, {
            signal: allocation.signal,
            beforeRun: allocation.commitGuard,
            lowerPriority: true,
          });
          if (protectionReason) {
            return undefined;
          }
        } else if (await worktreePathExists(path.join(candidate, ".git"))) {
          return undefined;
        }
        if (this.getConfig?.().worktreeRoot !== configuredRoot) {
          return undefined;
        }
        allocation.commitGuard();
        assertPathsCurrent();
        assertRecordCurrent?.();
        const target = path.join(
          fingerprintPath,
          retirement ? retiredCheckoutName(retirement.id) : `.openclaw-retired-${randomUUID()}`,
        );
        removalAttempted = true;
        await fs.rename(candidate, target);
        return target;
      });
      if (claimed === null) {
        return { kind: "gone" };
      }
      if (claimed === undefined) {
        return protectionReason
          ? {
              kind: "wait",
              reason: protectionReason,
              retryMs: BUSY_RETRY_MS,
              ...(custom ? {} : { deferred: true, preserved: candidate }),
            }
          : wait("worktree inventory changed", NOT_READY_RETRY_MS);
      }
      tree.path = claimed;
      const current = await lstatIfExists(claimed, "ENOENT");
      if (!current) {
        return { kind: "gone" };
      }
      if (!current.isDirectory() || current.dev !== source.dev || current.ino !== source.ino) {
        throw new Error(
          "Retired checkout changed while waiting for deletion; replacement preserved",
        );
      }
      assertCurrent();
      await deleteRetiredCheckout(claimed, env, guard.signal);
      return { kind: "reclaimed" };
    } catch (error) {
      guard.signal?.throwIfAborted();
      if (error instanceof RetiredCheckoutInUseError) {
        return { kind: "wait", reason: error.message, retryMs: BUSY_RETRY_MS, deferred: true };
      }
      if (hasErrnoCode(error, "ERR_SPAWN_BROKER_UNAVAILABLE")) {
        return { kind: "paused", error };
      }
      return {
        kind: "failed",
        error,
        retryMs: removalAttempted ? FAILURE_RETRY_MS : BUSY_RETRY_MS,
        ...(removalAttempted ? {} : { unclaimed: true as const }),
        ...(identity ? { identity } : {}),
      };
    }
  }
}

function wait(reason: string, retryMs: number): ReclaimOutcome {
  return { kind: "wait", reason, retryMs };
}

function treeKey(tree: QueuedTree): string {
  return tree.kind === "template" ? `template:${tree.record.id}` : worktreePathKey(tree.path);
}

async function reclaimProjection(target: string, guard: ReclaimGuard): Promise<ReclaimOutcome> {
  try {
    await nativeWorktreeFilesystem.remove(target, {
      signal: guard.signal,
      commitGuard: () => {
        guard.signal?.throwIfAborted();
        guard.commitGuard?.();
      },
    });
    return { kind: "reclaimed" };
  } catch (error) {
    guard.signal?.throwIfAborted();
    return { kind: "failed", error, retryMs: FAILURE_RETRY_MS };
  }
}

function pruneRate(times: number[], now: number): number[] {
  const first = times.findIndex((time) => time > now - RATE_WINDOW_MS);
  return first < 0 ? [] : first === 0 ? times : times.slice(first);
}

async function readDirectory(directory: string, errors: { directory: string; error: unknown }[]) {
  try {
    return await fs.readdir(directory, { withFileTypes: true });
  } catch (error) {
    if (isMissingPathError(error)) {
      return [];
    }
    log.warn(`Managed tree reclamation could not list ${directory}: ${String(error)}`);
    errors.push({ directory, error });
    return [];
  }
}

async function inspectQueued(target: string, errors: { directory: string; error: unknown }[]) {
  try {
    return await lstatIfExists(target);
  } catch (error) {
    log.warn(`Managed tree reclamation could not inspect ${target}: ${String(error)}`);
    errors.push({ directory: target, error });
    return undefined;
  }
}

function untilAborted(work: Promise<boolean>, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) {
    return Promise.resolve(false);
  }
  let stop = () => {};
  const aborted = new Promise<boolean>((resolve) => {
    const onAbort = () => resolve(false);
    signal.addEventListener("abort", onAbort, { once: true });
    stop = () => signal.removeEventListener("abort", onAbort);
  });
  return Promise.race([work, aborted]).finally(stop);
}

async function existingAncestor(target: string): Promise<string> {
  for (let current = path.resolve(target); ; current = path.dirname(current)) {
    if (await lstatIfExists(current).catch(() => undefined)) {
      return current;
    }
    if (path.dirname(current) === current) {
      return current;
    }
  }
}
