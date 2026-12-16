import fs from "node:fs/promises";
import path from "node:path";
import { isMissingPathError } from "../../infra/errors.js";
import { lstatIfExists } from "../../infra/path-existence.js";
import { runtimeProcessEntrypoints } from "../../infra/runtime-process-entrypoints.js";
import {
  resolveRuntimeWorkerArgv,
  resolveRuntimeWorkerUrl,
} from "../../infra/runtime-worker-url.js";
import { runCommandWithTimeout } from "../../process/exec-runner.js";
import { runOutsideCommandProcessScope } from "../../process/exec-spawn.js";
import { withChildProcessOperation } from "../../process/spawn-diagnostics.js";
import { WORKTREE_CHECKOUT_TIMEOUT_MS } from "./git.js";
import { defaultWorktreeRootKey, worktreePathKey } from "./orphan-paths.js";
import { RetiredCheckoutInUseError } from "./removal-errors.js";
import {
  RETIRED_CHECKOUT_IN_USE,
  type RetiredCheckoutBacklog,
} from "./retired-worktree-cleanup-contract.js";

const deletingCheckouts = new Map<string, number>();

export function markDeleting(key: string): () => void {
  deletingCheckouts.set(key, (deletingCheckouts.get(key) ?? 0) + 1);
  return () => {
    const count = deletingCheckouts.get(key) ?? 0;
    if (count <= 1) {
      deletingCheckouts.delete(key);
    } else {
      deletingCheckouts.set(key, count - 1);
    }
  };
}

export function isRetiredCheckoutDeletionPending(directory: string): boolean {
  return deletingCheckouts.has(worktreePathKey(directory));
}

function runRetiredCheckoutWorker(
  directory: string,
  mode: "backlog" | "preflight" | undefined,
  signal?: AbortSignal,
) {
  const argv = [
    process.execPath,
    ...resolveRuntimeWorkerArgv(
      resolveRuntimeWorkerUrl(runtimeProcessEntrypoints.retiredWorktreeCleanup),
    ),
    directory,
    ...(mode ? [mode] : []),
  ];
  return runOutsideCommandProcessScope(() =>
    withChildProcessOperation("worktree.cleanup", () =>
      runCommandWithTimeout(process.platform === "win32" ? argv : ["nice", "-n", "10", ...argv], {
        timeoutMs:
          mode === "backlog"
            ? 5_000
            : mode === "preflight"
              ? WORKTREE_CHECKOUT_TIMEOUT_MS
              : 30 * 60_000,
        killProcessTree: true,
        signal,
      }),
    ),
  );
}

export async function readRetiredCheckoutBacklog(
  root: string,
  signal?: AbortSignal,
): Promise<RetiredCheckoutBacklog | undefined> {
  try {
    await fs.access(root);
    const result = await runRetiredCheckoutWorker(root, "backlog", signal);
    if (result.termination === "exit" && result.code === 0) {
      const backlog: RetiredCheckoutBacklog = JSON.parse(result.stdout);
      return backlog;
    }
  } catch {
    signal?.throwIfAborted();
  }
  return undefined;
}

export async function deleteRetiredCheckout(
  directory: string,
  env: NodeJS.ProcessEnv,
  signal?: AbortSignal,
): Promise<void> {
  const retired = path.resolve(directory);
  const done = markDeleting(worktreePathKey(retired));
  try {
    await prepareRetiredCheckout(retired, env, signal);
    await runRetiredCheckoutDeletion(retired, signal);
  } finally {
    done();
  }
}

export async function prepareRetiredCheckout(
  retired: string,
  env: NodeJS.ProcessEnv,
  signal?: AbortSignal,
): Promise<void> {
  const marker = path.join(retired, ".git");
  const key = worktreePathKey(retired);
  {
    if (process.platform === "linux" && (await lstatIfExists(marker, "ENOENT"))) {
      const preflight = await runRetiredCheckoutWorker(retired, "preflight", signal);
      if (preflight.termination !== "exit" || preflight.code !== 0) {
        const reason = preflight.stderr.trim() || "Cannot verify that the retired checkout is idle";
        if (preflight.termination === "exit" && preflight.code === RETIRED_CHECKOUT_IN_USE) {
          throw new RetiredCheckoutInUseError(reason);
        }
        throw new Error(reason);
      }
    }
    const defaultRoot = await defaultWorktreeRootKey(env).catch(() => undefined);
    if (path.dirname(path.dirname(key)) === defaultRoot) {
      await fs.unlink(marker).catch((error: unknown) => {
        if (!isMissingPathError(error)) {
          throw error;
        }
      });
    }
  }
}

export async function runRetiredCheckoutDeletion(
  retired: string,
  signal?: AbortSignal,
): Promise<void> {
  const deleted = await runRetiredCheckoutWorker(retired, undefined, signal);
  if (deleted.termination === "exit" && deleted.code === RETIRED_CHECKOUT_IN_USE) {
    throw new RetiredCheckoutInUseError(
      deleted.stderr.trim() || "Cannot verify that the retired checkout is idle",
    );
  }
  if (deleted.termination !== "exit" || deleted.code !== 0) {
    throw new Error(deleted.stderr || "Retired checkout deletion did not complete");
  }
}
