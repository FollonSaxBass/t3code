import type { ServerProvider } from "@t3tools/contracts/server";
import { exhaustedUsageWindow, planUsageWindows } from "@t3tools/shared/usageLimits";

/** The account's current allowances, without readings from before a reset. */
function currentWindows(provider: ServerProvider, now: number) {
  const windows = planUsageWindows(provider.driver, provider.usageLimits?.windows ?? []);
  // Claude's monthly spend cap covers extra usage when the account has plan windows.
  const hasClaudePlanWindows =
    provider.driver === "claudeAgent" &&
    windows.some(({ id }) => id === "five_hour" || id === "seven_day");
  return windows.filter(
    ({ id, resetsAt }) =>
      !(hasClaudePlanWindows && id === "monthly_spend") && !(Date.parse(resetsAt ?? "") <= now),
  );
}

/** The current windows that can each stop this model alone, by the shared rule of its driver. */
function blockingWindows(provider: ServerProvider, now: number, model: string | null) {
  const { usageLimits } = provider;
  if (usageLimits === undefined) return [];
  return currentWindows(provider, now).filter(({ id }) =>
    exhaustedUsageWindow(
      {
        ...provider,
        usageLimits: {
          ...usageLimits,
          windows: usageLimits.windows.map((window) => ({
            ...window,
            usedPercent: window.id === id ? 100 : 0,
          })),
        },
      },
      now,
      model,
    ),
  );
}

/** The used-up window that keeps this model stopped for the longest. */
export function usedUpWindow(provider: ServerProvider | undefined, now: number, model: string) {
  const first = exhaustedUsageWindow(provider, now, model);
  if (provider === undefined || first === undefined) return undefined;
  const resetOf = ({ resetsAt }: { readonly resetsAt?: string | undefined }) =>
    Date.parse(resetsAt ?? "") || Infinity;
  return blockingWindows(provider, now, model)
    .filter(({ usedPercent }) => usedPercent >= 100)
    .reduce((last, window) => (resetOf(window) > resetOf(last) ? window : last), first);
}

/** 0 only when used up, so a nearly spent allowance still reads as usable. */
const leftPercent = (usedPercent: number) =>
  usedPercent >= 100 ? 0 : Math.max(1, Math.round(100 - Math.max(0, usedPercent)));

/** What `orchestrator_capabilities` tells an agent about an account's usage. */
export function usageLeft(provider: ServerProvider, now: number) {
  const windows = currentWindows(provider, now);
  if (provider.usageLimits === undefined || windows.length === 0) return undefined;
  return {
    checkedAt: provider.usageLimits.checkedAt,
    windows: windows.map((window) => ({
      label: window.label,
      leftPercent: leftPercent(window.usedPercent),
      ...(window.resetsAt === undefined ? {} : { resetsAt: window.resetsAt }),
      ...(window.overageAllowed ? { overageAllowed: true as const } : {}),
    })),
  };
}

/** Two instances signed into one account spend the same usage, whatever their readings say. */
const sharesLogin = (a: ServerProvider, b: ServerProvider) =>
  a.driver === b.driver &&
  a.auth.email !== undefined &&
  a.auth.email.toLowerCase() === b.auth.email?.toLowerCase() &&
  (a.auth.workspaceId === undefined ||
    b.auth.workspaceId === undefined ||
    a.auth.workspaceId === b.auth.workspaceId);

/** Why a delegation to a used-up account is refused, and which accounts can take it now. */
export function usedUpAccountMessage(input: {
  readonly target: ServerProvider;
  readonly model: string;
  readonly window: { readonly label: string; readonly resetsAt?: string | undefined };
  /** Instances that can run a child of this thread. */
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly now: number;
}) {
  const { target, model, window, now } = input;
  const same: Array<string> = [];
  const other: Array<string> = [];
  for (const provider of input.providers) {
    if (provider.instanceId === target.instanceId || sharesLogin(provider, target)) continue;
    // An account that reports no limits can be metered, so it is not offered here.
    if (!provider.usageLimits?.windows.length) continue;
    const hasModel = provider.models.some(
      ({ slug, aliases }) => slug === model || aliases?.includes(model),
    );
    const scope = hasModel ? model : null;
    if (exhaustedUsageWindow(provider, now, scope)) continue;
    const windows = blockingWindows(provider, now, scope);
    const left = Math.min(...windows.map(({ usedPercent }) => leftPercent(usedPercent)));
    (hasModel ? same : other).push(
      windows.length === 0 ? provider.instanceId : `${provider.instanceId} (${left}% left)`,
    );
  }
  const accounts = [
    ...(same.length === 0 ? [] : [`with ${model}: ${same.join(", ")}`]),
    ...(other.length === 0 ? [] : [`with other models: ${other.join(", ")}`]),
  ];
  return [
    `${target.instanceId} has used up its ${window.label} limit${window.resetsAt === undefined ? "" : ` until ${window.resetsAt}`}. No task was started.`,
    accounts.length === 0
      ? "No other account reports usage left."
      : `Accounts with usage left: ${accounts.join("; ")}. Use one if the user's instructions allow it.`,
    "To start here anyway, pass ignoreUsageLimit: true: the child then waits for the reset or stops at the limit.",
  ].join(" ");
}
