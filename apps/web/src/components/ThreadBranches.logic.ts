import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { formatSubagentDisplayTitle } from "@t3tools/client-runtime/state/subagent-display";
import { effectiveSnoozed } from "@t3tools/client-runtime/state/thread-settled";
import { resolveThreadListRowStatus } from "@t3tools/client-runtime/state/thread-status";
import {
  normalizeSubagentStatus,
  resolveShellReconciledSubagentTiming,
} from "@t3tools/client-runtime/state/thread-subagents";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2ThreadShell,
  type ThreadBranch,
} from "@t3tools/contracts/orchestrationV2";
import type { BranchAgent, BranchRow } from "./BranchTimeline";

export const formatBranchTime = (time: number) =>
  new Date(time).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });

/** Both lists rise; a value outside `from` takes the nearest end. */
const interpolate = (from: readonly number[], to: readonly number[], value: number) => {
  const next = from.findIndex((point) => point >= value);
  if (next <= 0) return next === 0 ? to[0]! : to.at(-1)!;
  const [a, b] = [from[next - 1]!, from[next]!];
  return to[next - 1]! + ((value - a) / (b - a)) * (to[next]! - to[next - 1]!);
};

/**
 * Places times on an axis from 0 to 1. A tree can span days and have all its launches in one hour,
 * so most of the axis goes to the moments when something starts or ends, and the rest to the clock.
 */
export function branchTimeScale(start: number, end: number, moments: readonly number[]) {
  const last = Math.max(end, start + 1);
  const points = [
    ...new Set([start, ...moments.filter((time) => time > start && time < last), last]),
  ].toSorted((a, b) => a - b);
  const shares = points.map(
    (time, i) => (0.35 * (time - start)) / (last - start) + (0.65 * i) / (points.length - 1),
  );
  return {
    share: (time: number) => interpolate(points, shares, time),
    time: (share: number) => interpolate(shares, points, share),
  };
}

/**
 * What a row says, in the sidebar's terms. `activity` is the sidebar's own status, or the time of
 * the last work when it has none. The shell leaves out older settled and archived threads; those
 * have only what the server sent.
 */
export function resolveBranchState(
  branch: Pick<ThreadBranch, "settled" | "archived">,
  shell: EnvironmentThreadShell | undefined,
  lastVisitedAt: string | undefined,
  now: string,
): { label: "activity" | "snoozed" | "settled" | "archived"; tone: BranchRow["tone"] } {
  if (shell === undefined) {
    if (branch.archived) return { label: "archived", tone: "settled" };
    return branch.settled
      ? { label: "settled", tone: "settled" }
      : { label: "activity", tone: "open" };
  }
  // The sidebar keeps a snoozed thread there through background work, and wakes it for a request.
  if (effectiveSnoozed(shell, { now })) return { label: "snoozed", tone: "settled" };
  const status = resolveThreadListRowStatus({ ...shell, lastVisitedAt });
  const working = status === "preparing" || status === "working" || status === "waiting";
  if (working) return { label: "activity", tone: "working" };
  if (["approval", "input", "action", "request"].includes(status)) {
    return { label: "activity", tone: "attention" };
  }
  if (shell.archivedAt !== null) return { label: "archived", tone: "settled" };
  if (shell.settledOverride === "settled") return { label: "settled", tone: "settled" };
  return {
    label: "activity",
    tone: status === "failed" || status === "limited" ? "failed" : "open",
  };
}

/** A run newer than the record the server read, or one still going, wins over that record. */
export function resolveBranchAgent(
  { id, title, created, status, recorded }: ThreadBranch["agents"][number],
  shell: OrchestrationV2ThreadShell | undefined,
): BranchAgent {
  // A queued message removed before it ran is the newest run, but did nothing to the last result.
  const removed =
    shell?.status === "cancelled" && !shell.activityRunStatus && !shell.latestRunStartedAt;
  const live =
    shell && !removed && resolveShellReconciledSubagentTiming(Date.parse(recorded), shell);
  const current = live ? live.status : normalizeSubagentStatus(status);
  return {
    id,
    title: formatSubagentDisplayTitle(shell?.title ?? title),
    created,
    status: current,
    active: isOrchestrationV2WorkActive(current),
  };
}
