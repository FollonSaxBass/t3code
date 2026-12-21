import type { ServerProvider } from "@t3tools/contracts/server";
import {
  DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL,
  ServerSettingsError,
} from "@t3tools/contracts/settings";
import { resolveServerBackgroundActivitySettings } from "@t3tools/shared/backgroundActivitySettings";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Semaphore from "effect/Semaphore";
import * as Tracer from "effect/Tracer";

import * as ProviderHost from "./ProviderHost.ts";
import {
  applyUsageLimitsUpdate,
  makeUsageLimits,
  resolveUsageLimitsAfterProbe,
  usageCredentialKeys,
  usageProbeTime,
} from "./usageLimits.ts";
import type { ManagedServerProvider } from "./snapshot.ts";

interface ProviderSnapshotState {
  readonly snapshot: ServerProvider;
  readonly enrichmentGeneration: number;
  // null preserves an explicitly cleared plan across probes and enrichment.
  readonly usageAuthLabel: string | null | undefined;
  readonly checked: boolean;
  // False while an explicit refresh holds publication for its one-shot enrichment.
  readonly published: boolean;
}

function withUsageLimits(
  snapshot: ServerProvider,
  usageLimits: ServerProvider["usageLimits"],
  auth: ServerProvider["auth"],
): ServerProvider {
  if (snapshot.auth === auth && snapshot.usageLimits === usageLimits) return snapshot;
  if (auth !== snapshot.auth) {
    const credential = usageCredentialKeys.get(snapshot.auth);
    if (credential) usageCredentialKeys.set(auth, credential);
  }
  if (usageLimits) return { ...snapshot, auth, usageLimits };
  const { usageLimits: _previous, ...rest } = snapshot;
  return { ...rest, auth };
}

// A probe cannot know the latest version, so until enrichment looks it up again, keep the last
// answer for the same installed version. Otherwise known updates blink out on every recheck.
function keepKnownLatestVersion(previous: ServerProvider, probed: ServerProvider): ServerProvider {
  const known = previous.versionAdvisory;
  const currentVersion =
    probed.installedVersion !== undefined ? probed.installedVersion : probed.version;
  return probed.enabled &&
    probed.installed &&
    known?.latestVersion &&
    !probed.versionAdvisory?.latestVersion &&
    known.currentVersion === currentVersion
    ? { ...probed, versionAdvisory: known }
    : probed;
}

/**
 * Drops an unsupported reading that `auth` may have outgrown, such as an API key replaced by a
 * subscription. Keeping it through a failed read would also stop recovery and streamed windows.
 */
function limitsForSignIn(
  { auth: previous, usageLimits }: ServerProvider,
  auth: ServerProvider["auth"],
) {
  if (usageLimits?.unavailable?.reason !== "unsupported") return usageLimits;
  const signedOut = (value: ServerProvider["auth"]) => value.status === "unauthenticated";
  const changed =
    previous.endpointUnknown ||
    signedOut(previous) !== signedOut(auth) ||
    // A failed check omits the type and endpoint.
    (previous.type !== undefined && auth.type !== undefined && previous.type !== auth.type) ||
    (auth.status === "authenticated" &&
      !auth.endpointUnknown &&
      previous.endpoint !== auth.endpoint);
  return changed ? undefined : usageLimits;
}

const FAILED_CHECK_RECHECK_DELAY_MS = 30_000;
const MIN_SCHEDULED_REFRESH_INTERVAL_MS = 60_000;
// Bounds `provider.refresh` so a stalled or long-lived enrichment cannot wedge callers indefinitely.
const ENRICHMENT_REFRESH_TIMEOUT = Duration.seconds(25);

/**
 * True inside a `checkProvider` whose failure over a ready provider is discarded for a recheck.
 * A provider that also records check results in its own state must leave that failure out of it.
 */
export const DeferringFailedCheck = Context.Reference<boolean>("t3/provider/DeferringFailedCheck", {
  defaultValue: () => false,
});

type UsageLimitsProbeResult =
  | ServerProvider["usageLimits"]
  | {
      readonly usageLimits: ServerProvider["usageLimits"];
      readonly auth?: {
        readonly email?: string | undefined;
        readonly workspaceId?: string | undefined;
        readonly label?: string | undefined;
      };
    };

function unpackUsageLimitsProbe(result: UsageLimitsProbeResult) {
  if (result !== undefined && "usageLimits" in result) {
    return result;
  }
  return { usageLimits: result, auth: undefined };
}

export const ClearProviderUsage = Context.Reference<Effect.Effect<void>>(
  "t3/provider/ClearProviderUsage",
  { defaultValue: () => Effect.void },
);

/** True inside a `checkProvider` started by the unattended schedule rather than a client. */
export const UnattendedProviderCheck = Context.Reference<boolean>(
  "t3/provider/UnattendedProviderCheck",
  { defaultValue: () => false },
);

export const makeManagedServerProvider = Effect.fn("makeManagedServerProvider")(function* <
  Settings,
>(input: {
  readonly resolveMaintenance: ManagedServerProvider["resolveMaintenance"];
  readonly getSettings: Effect.Effect<Settings, ServerSettingsError>;
  readonly streamSettings: Stream.Stream<Settings>;
  readonly haveSettingsChanged: (previous: Settings, next: Settings) => boolean;
  readonly initialSnapshot: (settings: Settings) => Effect.Effect<ServerProvider>;
  /** Undefined skips publication when a probe is still shutting down. */
  readonly checkProvider: Effect.Effect<ServerProvider | undefined, ServerSettingsError>;
  readonly checkUsageLimits?: Effect.Effect<UsageLimitsProbeResult>;
  /** While usage reads probeFailed, the interval reruns only `checkUsageLimits`, not the full check. */
  readonly recoverUsageOnInterval?: boolean;
  /** Rereads shown usage windows on the interval; an undefined result keeps the current reading. */
  readonly refreshUsageOnInterval?: Effect.Effect<UsageLimitsProbeResult>;
  readonly invalidateUsageCache?: Effect.Effect<void>;
  readonly enrichSnapshot?: (input: {
    readonly settings: Settings;
    readonly snapshot: ServerProvider;
    readonly getSnapshot: Effect.Effect<ServerProvider>;
    readonly publishSnapshot: (snapshot: ServerProvider) => Effect.Effect<void>;
    /**
     * Releases explicit `refresh` callers waiting for this enrichment pass without exiting the
     * fiber. Use when `enrichSnapshot` also keeps a long-lived stream open after initial work.
     */
    readonly signalEnriched: Effect.Effect<void>;
  }) => Effect.Effect<void>;
  /**
   * Set true when `enrichSnapshot` performs bounded one-shot work (such as version-advisory
   * lookup) that explicit `refresh` callers should wait for before publishing.
   */
  readonly awaitEnrichmentOnRefresh?: boolean;
  readonly refreshInterval?: Duration.Input;
  readonly refreshOnInterval?: boolean | ((snapshot: ServerProvider) => boolean);
  /** Counts the first interval from the end of the startup check instead of from creation. */
  readonly delayFirstInterval?: boolean;
  /** Waits for a check this instance's previous driver still runs; the first check retries after it. */
  readonly waitForPreviousCheck?: Effect.Effect<void>;
  /**
   * Checks on this plan without a client asking for provider status and while the screen is
   * locked, for snapshots read outside T3 through the status cache. The other host pauses apply.
   * Client polling and confirmation of a failed periodic check wait at least 60 seconds.
   */
  readonly unattendedRefreshInterval?: (
    snapshot: ServerProvider,
    configuredMs: number,
  ) => Effect.Effect<{ readonly intervalMs: number; readonly jitter: boolean } | undefined>;
  /** Publish usage as reported by the probe, without merging previous readings or turn updates. */
  readonly probeOnlyUsage?: boolean;
  /** Check that the probe still owns its usage windows at publication. */
  readonly isProbedUsageCurrent?: () => boolean;
  readonly checkProviderOnSettingsChange?: (previous: Settings, next: Settings) => boolean;
  /** A published check this accepts is retried after 30 seconds instead of the full interval. */
  readonly retryCheckSoon?: (snapshot: ServerProvider) => boolean;
}): Effect.fn.Return<
  ManagedServerProvider & { readonly clearUsage: Effect.Effect<void> },
  ServerSettingsError,
  Scope.Scope | ProviderHost.ProviderHost
> {
  const host = yield* ProviderHost.ProviderHost;
  const refreshSemaphore = yield* Semaphore.make(1);
  const usageRefreshSemaphore = yield* Semaphore.make(1);
  const usageRefreshQueued = yield* Ref.make<symbol | null>(null);
  const changesPubSub = yield* Effect.acquireRelease(
    PubSub.unbounded<ServerProvider>(),
    PubSub.shutdown,
  );
  const initialSettings = yield* input.getSettings;
  const initialSnapshot = yield* input.initialSnapshot(initialSettings);
  const unattendedWake = input.unattendedRefreshInterval
    ? yield* Queue.sliding<void>(1)
    : undefined;
  const failedCheckRecheckDelayMs = unattendedWake
    ? MIN_SCHEDULED_REFRESH_INTERVAL_MS
    : FAILED_CHECK_RECHECK_DELAY_MS;
  // The unattended deadline counts from the last published check or unattended attempt.
  const unattendedBaseRef = yield* Ref.make(yield* Clock.currentTimeMillis);
  // Checks published after the first one; the client timer skips a cycle that saw one.
  const laterChecksPublishedRef = yield* Ref.make(0);
  const refreshIntervalChanges = yield* Queue.sliding<void>(1);
  const snapshotStateRef = yield* Ref.make<ProviderSnapshotState>({
    snapshot: initialSnapshot,
    enrichmentGeneration: 0,
    usageAuthLabel: undefined,
    checked: false,
    published: true,
  });
  const settingsRef = yield* Ref.make(initialSettings);
  const recheckAtRef = yield* Ref.make<number | undefined>(undefined);
  const firstCheck = yield* Deferred.make<void>();
  const enrichmentFiberRef = yield* Ref.make<Fiber.Fiber<void, unknown> | null>(null);
  const enrichmentBarrierRef = yield* Ref.make<{
    readonly generation: number;
    readonly done: Deferred.Deferred<void>;
  } | null>(null);
  const scope = yield* Effect.scope;
  const awaitEnrichmentOnRefresh =
    input.enrichSnapshot !== undefined && input.awaitEnrichmentOnRefresh === true;

  const publishPendingSnapshot = (generation: number) =>
    Ref.modify(snapshotStateRef, (state) =>
      state.enrichmentGeneration === generation && !state.published
        ? ([state.snapshot, { ...state, published: true }] as const)
        : ([null, state] as const),
    ).pipe(
      Effect.flatMap((snapshot) =>
        snapshot === null ? Effect.void : PubSub.publish(changesPubSub, snapshot),
      ),
    );

  const clearUsage = Ref.modify(snapshotStateRef, (state) => {
    const { usageLimits } = state.snapshot;
    if (usageLimits === undefined || usageLimits.unavailable) return [undefined, state] as const;
    const snapshot = withUsageLimits(state.snapshot, undefined, state.snapshot.auth);
    return [snapshot, { ...state, snapshot, usageAuthLabel: undefined }] as const;
  }).pipe(
    Effect.flatMap((snapshot) =>
      snapshot ? PubSub.publish(changesPubSub, snapshot).pipe(Effect.asVoid) : Effect.void,
    ),
  );

  const publishEnrichedSnapshot = Effect.fn("publishEnrichedSnapshot")(function* (
    generation: number,
    nextSnapshot: ServerProvider,
  ) {
    const snapshotToPublish = yield* Ref.modify(snapshotStateRef, (state) => {
      if (state.enrichmentGeneration !== generation) {
        return [null, state] as const;
      }
      // Enrichment must not revert usage updates newer than its input snapshot.
      const merged = withUsageLimits(
        nextSnapshot,
        state.snapshot.usageLimits,
        state.usageAuthLabel === undefined
          ? nextSnapshot.auth
          : { ...nextSnapshot.auth, label: state.usageAuthLabel ?? undefined },
      );
      if (state.published && Equal.equals(state.snapshot, merged)) {
        return [null, state] as const;
      }
      return [merged, { ...state, snapshot: merged, published: true }] as const;
    });
    if (snapshotToPublish === null) {
      return;
    }
    yield* PubSub.publish(changesPubSub, snapshotToPublish);
  });

  const restartSnapshotEnrichment = Effect.fn("restartSnapshotEnrichment")(function* (
    settings: Settings,
    snapshot: ServerProvider,
    generation: number,
  ) {
    const barrier =
      input.enrichSnapshot && snapshot.enabled
        ? { generation, done: yield* Deferred.make<void>() }
        : null;
    yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        // Publish the replacement barrier before interrupting the previous fiber so callers waiting
        // on the old barrier observe the new one instead of a transient null gap. Complete the
        // replaced barrier ourselves too in case the previous fiber is interrupted before its
        // `onExit` handler ever runs.
        const previousBarrier = yield* Ref.getAndSet(enrichmentBarrierRef, barrier);
        const releasePrevious =
          previousBarrier === null
            ? Effect.void
            : Deferred.succeed(previousBarrier.done, undefined).pipe(Effect.asVoid);
        const previousFiber = yield* Ref.getAndSet(enrichmentFiberRef, null);
        if (previousFiber) {
          yield* restore(Fiber.interrupt(previousFiber).pipe(Effect.ignore)).pipe(
            Effect.ensuring(releasePrevious),
          );
        } else {
          yield* releasePrevious;
        }

        if (!input.enrichSnapshot || !snapshot.enabled || barrier === null) {
          return;
        }

        const signalEnriched = publishPendingSnapshot(generation).pipe(
          Effect.ensuring(Deferred.succeed(barrier.done, undefined)),
          Effect.asVoid,
        );

        const fiber = yield* Effect.interruptible(
          input.enrichSnapshot({
            settings,
            snapshot,
            getSnapshot: Ref.get(snapshotStateRef).pipe(Effect.map((state) => state.snapshot)),
            publishSnapshot: (nextSnapshot) => publishEnrichedSnapshot(generation, nextSnapshot),
            signalEnriched,
          }),
        ).pipe(
          Effect.onExit((exit) =>
            (Exit.hasInterrupts(exit) ? Effect.void : publishPendingSnapshot(generation)).pipe(
              Effect.ensuring(Deferred.succeed(barrier.done, undefined)),
            ),
          ),
          Effect.ignoreCause({ log: true }),
          Effect.forkIn(scope),
        );

        yield* Ref.set(enrichmentFiberRef, fiber);
      }).pipe(
        Effect.onInterrupt(() =>
          publishPendingSnapshot(generation).pipe(
            Effect.ensuring(
              barrier === null
                ? Effect.void
                : Ref.update(enrichmentBarrierRef, (current) =>
                    current === barrier ? null : current,
                  ).pipe(Effect.andThen(Deferred.succeed(barrier.done, undefined)), Effect.asVoid),
            ),
          ),
        ),
      ),
    );
  });

  const applySnapshotBase = Effect.fn("applySnapshot")(function* (
    nextSettings: Settings,
    options?: {
      readonly forceRefresh?: boolean;
      readonly deferFailure?: boolean;
      readonly deferPublish?: boolean;
    },
  ) {
    const previousSettings = yield* Ref.get(settingsRef);
    const settingsChanged =
      options?.forceRefresh === true || input.haveSettingsChanged(previousSettings, nextSettings);
    // Nothing watches credential files, so any settings apply rechecks a failed sign-in.
    const { snapshot: currentSnapshot } = yield* Ref.get(snapshotStateRef);
    const forceRefresh =
      options?.forceRefresh === true ||
      (currentSnapshot.enabled && currentSnapshot.auth.status === "unauthenticated");
    if (!forceRefresh && !settingsChanged) {
      yield* Ref.set(settingsRef, nextSettings);
      return yield* Ref.get(snapshotStateRef).pipe(Effect.map((state) => state.snapshot));
    }

    if (
      !forceRefresh &&
      input.checkProviderOnSettingsChange?.(previousSettings, nextSettings) === false
    ) {
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const { snapshot, generation } = yield* Ref.modify(snapshotStateRef, (state) => {
            const nextGeneration = state.enrichmentGeneration + 1;
            return [
              { snapshot: state.snapshot, generation: nextGeneration },
              { ...state, enrichmentGeneration: nextGeneration },
            ] as const;
          });
          yield* Ref.set(settingsRef, nextSettings);
          yield* restore(restartSnapshotEnrichment(nextSettings, snapshot, generation)).pipe(
            Effect.onInterrupt(() => publishPendingSnapshot(generation)),
          );
          return snapshot;
        }),
      );
    }

    // A probe without usage must not erase a report published while its I/O was in flight.
    const usageBeforeProbe = currentSnapshot.usageLimits;
    const deferFailure =
      options?.deferFailure === true &&
      currentSnapshot.enabled &&
      currentSnapshot.status === "ready";
    const probedSnapshot = yield* input.checkProvider.pipe(
      Effect.provideService(DeferringFailedCheck, deferFailure),
      Effect.provideService(ClearProviderUsage, clearUsage),
    );
    if (probedSnapshot === undefined) return (yield* Ref.get(snapshotStateRef)).snapshot;
    // One failed periodic check over a ready provider is often transient; recheck before showing it.
    if (
      deferFailure &&
      probedSnapshot.status === "error" &&
      probedSnapshot.auth.status !== "unauthenticated"
    ) {
      const now = yield* Clock.currentTimeMillis;
      yield* Ref.set(recheckAtRef, now + failedCheckRecheckDelayMs);
      if (unattendedWake) {
        yield* Ref.set(unattendedBaseRef, now);
        yield* Queue.offer(unattendedWake, undefined);
        if (yield* UnattendedProviderCheck) yield* Queue.offer(refreshIntervalChanges, undefined);
      }
      return (yield* Ref.get(snapshotStateRef)).snapshot;
    }
    const deferPublish =
      options?.deferPublish === true &&
      input.enrichSnapshot !== undefined &&
      probedSnapshot.enabled;
    const nextSnapshot = yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const { snapshot, generation, wasChecked } = yield* Ref.modify(
          snapshotStateRef,
          (state) => {
            const nextGeneration = input.enrichSnapshot
              ? state.enrichmentGeneration + 1
              : state.enrichmentGeneration;
            // Failed reads can only retain limits for the same account, workspace and home.
            const previous = state.snapshot.auth;
            const differs = (a: string | undefined, b: string | undefined) =>
              a !== undefined && b !== undefined && a !== b;
            const switchedAccount =
              usageCredentialKeys.get(probedSnapshot.auth) !== usageCredentialKeys.get(previous) ||
              differs(probedSnapshot.auth.email?.toLowerCase(), previous.email?.toLowerCase()) ||
              differs(probedSnapshot.auth.workspaceId, previous.workspaceId);
            const switchedHome = probedSnapshot.homeFingerprint !== state.snapshot.homeFingerprint;
            const replacesUsage = switchedAccount || switchedHome || input.probeOnlyUsage === true;
            const reportedUsage = probedSnapshot.usageLimits;
            const probedUsage =
              reportedUsage &&
              !reportedUsage.unavailable &&
              input.isProbedUsageCurrent?.() === false
                ? undefined
                : reportedUsage;
            const usageLimits = replacesUsage
              ? probedUsage
              : probedUsage === undefined && state.snapshot.usageLimits !== usageBeforeProbe
                ? state.snapshot.usageLimits
                : resolveUsageLimitsAfterProbe({
                    published: limitsForSignIn(state.snapshot, probedSnapshot.auth),
                    probed: probedUsage,
                    retainedWorkspace: probedSnapshot.auth.workspaceId ? undefined : state.snapshot,
                  });
            const workspaceId =
              replacesUsage ||
              !usageLimits ||
              probedSnapshot.auth.status !== "authenticated" ||
              probedSnapshot.auth.type !== previous.type
                ? undefined
                : state.snapshot.auth.workspaceId;
            const usageAuthLabel =
              !replacesUsage && usageLimits?.checkedAt === state.snapshot.usageLimits?.checkedAt
                ? state.usageAuthLabel
                : undefined;
            let auth = probedSnapshot.auth;
            if (usageAuthLabel !== undefined)
              auth = { ...auth, label: usageAuthLabel ?? undefined };
            if (workspaceId && !auth.workspaceId) auth = { ...auth, workspaceId };
            const usageSnapshot = withUsageLimits(probedSnapshot, usageLimits, auth);
            const next = input.enrichSnapshot
              ? keepKnownLatestVersion(state.snapshot, usageSnapshot)
              : usageSnapshot;
            return [
              { snapshot: next, generation: nextGeneration, wasChecked: state.checked },
              {
                snapshot: next,
                enrichmentGeneration: nextGeneration,
                usageAuthLabel,
                checked: true,
                published: !deferPublish,
              },
            ] as const;
          },
        );
        yield* Ref.set(settingsRef, nextSettings);
        const retryAt = input.retryCheckSoon?.(snapshot)
          ? (yield* Clock.currentTimeMillis) + FAILED_CHECK_RECHECK_DELAY_MS
          : undefined;
        if ((yield* Ref.getAndSet(recheckAtRef, retryAt)) !== retryAt) {
          yield* Queue.offer(refreshIntervalChanges, undefined);
        }
        if (!deferPublish) {
          yield* PubSub.publish(changesPubSub, snapshot);
        }
        if (wasChecked) yield* Ref.update(laterChecksPublishedRef, (count) => count + 1);
        if (unattendedWake) {
          yield* Ref.set(unattendedBaseRef, yield* Clock.currentTimeMillis);
          yield* Queue.offer(unattendedWake, undefined);
        }
        yield* restore(restartSnapshotEnrichment(nextSettings, snapshot, generation)).pipe(
          Effect.onInterrupt(() => publishPendingSnapshot(generation)),
        );
        return snapshot;
      }),
    );
    return nextSnapshot;
  });
  const applySnapshot = (
    nextSettings: Settings,
    options?: { readonly forceRefresh?: boolean; readonly deferPublish?: boolean },
  ) => refreshSemaphore.withPermits(1)(applySnapshotBase(nextSettings, options));

  // Providers call this on every token-usage tick, usually without changing the snapshot.
  const applyUsageLimits: ManagedServerProvider["applyUsageLimits"] = Effect.fnUntraced(
    function* (update) {
      if (input.probeOnlyUsage) return;
      const snapshotToPublish = yield* Ref.modify(snapshotStateRef, (state) => {
        const complete = update.complete && update.windows.length > 0;
        const previous = state.snapshot.usageLimits;
        const usageLimits = update.needsUsageAccess
          ? previous?.needsUsageAccess
            ? previous
            : { checkedAt: update.checkedAt, windows: [], needsUsageAccess: true as const }
          : complete
            ? makeUsageLimits(update)
            : applyUsageLimitsUpdate({ previous, update, checkedAt: update.checkedAt });
        const { auth } = state.snapshot;
        const label = update.windows.length > 0 ? update.authLabel : undefined;
        const clearsLabel = complete && !update.keepAuthLabel;
        const relabel =
          (label !== undefined || (clearsLabel && state.usageAuthLabel !== undefined)) &&
          label !== auth.label;
        if (usageLimits === state.snapshot.usageLimits && !relabel) {
          return [null, state] as const;
        }
        const snapshot = withUsageLimits(
          state.snapshot,
          usageLimits,
          relabel ? { ...auth, label } : auth,
        );
        return [
          state.published ? snapshot : null,
          {
            ...state,
            snapshot,
            usageAuthLabel: label ?? (clearsLabel ? null : state.usageAuthLabel),
          },
        ] as const;
      });
      if (snapshotToPublish !== null) {
        yield* PubSub.publish(changesPubSub, snapshotToPublish);
      }
    },
  );

  const awaitEnrichment = Effect.fn("ManagedServerProvider.awaitEnrichment")(function* () {
    while (true) {
      const barrier = yield* Ref.get(enrichmentBarrierRef);
      if (barrier === null) return;
      const completed = yield* Deferred.await(barrier.done).pipe(
        Effect.timeoutOption(ENRICHMENT_REFRESH_TIMEOUT),
      );
      const current = yield* Ref.get(enrichmentBarrierRef);
      if (Option.isNone(completed)) {
        // Only publish if this exact generation is still active; if a newer refresh already
        // replaced it, wait on the replacement with its own deadline instead of flushing its probe.
        if (current !== barrier) continue;
        yield* publishPendingSnapshot(barrier.generation);
        return;
      }
      if (current === barrier) return;
    }
  });

  const refreshSnapshot = Effect.fn("refreshSnapshot")(function* () {
    const nextSettings = yield* input.getSettings;
    const probed = yield* applySnapshot(nextSettings, {
      forceRefresh: true,
      deferPublish: awaitEnrichmentOnRefresh,
    });
    if (!awaitEnrichmentOnRefresh) {
      return probed;
    }
    yield* awaitEnrichment();
    return yield* Ref.get(snapshotStateRef).pipe(Effect.map((state) => state.snapshot));
  });

  const canRefreshUsage = (snapshot: ServerProvider) => {
    if (!snapshot.enabled) return false;
    if (input.checkUsageLimits !== undefined) {
      return snapshot.installed && snapshot.auth.status !== "unauthenticated";
    }
    return (
      snapshot.usageLimits !== undefined &&
      snapshot.usageLimits.unavailable?.reason !== "unsupported"
    );
  };

  const applyUsageLimitsProbe = Effect.fn("ManagedServerProvider.applyUsageLimitsProbe")(function* (
    checkUsageLimits: Effect.Effect<UsageLimitsProbeResult>,
  ) {
    const { snapshot: before } = yield* Ref.get(snapshotStateRef);
    if (!canRefreshUsage(before)) return;
    const { usageLimits: probed, auth: probedAuth } = unpackUsageLimitsProbe(
      yield* checkUsageLimits.pipe(Effect.provideService(ClearProviderUsage, clearUsage)),
    );
    if (probed === undefined) return;
    const next = yield* Ref.modify(snapshotStateRef, (state) => {
      if (!state.snapshot.enabled || state.snapshot.auth.status === "unauthenticated") {
        return [null, state] as const;
      }
      const differs = (a: string | undefined, b: string | undefined) =>
        a !== undefined && b !== undefined && a !== b;
      const concurrentSwitch =
        usageCredentialKeys.get(state.snapshot.auth) !== usageCredentialKeys.get(before.auth) ||
        differs(state.snapshot.auth.email?.toLowerCase(), before.auth.email?.toLowerCase()) ||
        differs(state.snapshot.auth.workspaceId, before.auth.workspaceId);
      if (concurrentSwitch) return [null, state] as const;
      const probedSwitched =
        probedAuth !== undefined &&
        (differs(probedAuth.email?.toLowerCase(), state.snapshot.auth.email?.toLowerCase()) ||
          differs(probedAuth.workspaceId, state.snapshot.auth.workspaceId));
      const usageLimits =
        probedSwitched || input.probeOnlyUsage
          ? probed
          : resolveUsageLimitsAfterProbe({
              published: limitsForSignIn(state.snapshot, state.snapshot.auth),
              probed,
              retainedWorkspace: probedAuth?.workspaceId ? undefined : state.snapshot,
            });
      const baseAuth = state.snapshot.auth;
      let nextAuth = baseAuth;
      if (probedSwitched && probedAuth) {
        const { email: _e, workspaceId: _w, label: _l, ...restAuth } = baseAuth;
        nextAuth = {
          ...restAuth,
          ...(probedAuth.email ? { email: probedAuth.email } : {}),
          ...(probedAuth.workspaceId ? { workspaceId: probedAuth.workspaceId } : {}),
          ...(probedAuth.label ? { label: probedAuth.label } : {}),
        };
      } else if (probedAuth) {
        const email = baseAuth.email ?? probedAuth.email;
        const workspaceId = baseAuth.workspaceId ?? probedAuth.workspaceId;
        const label = probedAuth.label ?? baseAuth.label;
        if (
          email !== baseAuth.email ||
          workspaceId !== baseAuth.workspaceId ||
          label !== baseAuth.label
        ) {
          nextAuth = {
            ...baseAuth,
            ...(email ? { email } : {}),
            ...(workspaceId ? { workspaceId } : {}),
            ...(label ? { label } : {}),
          };
        }
      }
      const snapshot = withUsageLimits(state.snapshot, usageLimits, nextAuth);
      const usageAuthLabel = probedSwitched
        ? undefined
        : (probedAuth?.label ?? state.usageAuthLabel);
      if (
        Equal.equals(state.snapshot, snapshot) &&
        usageAuthLabel === state.usageAuthLabel &&
        usageProbeTime(state.snapshot) === usageProbeTime(snapshot)
      ) {
        return [null, state] as const;
      }
      // Enrichment still running for the previous account must not republish its auth.
      const enrichmentGeneration = state.enrichmentGeneration + (probedSwitched ? 1 : 0);
      const published = state.published || probedSwitched;
      return [
        published ? snapshot : null,
        { ...state, snapshot, usageAuthLabel, enrichmentGeneration, published },
      ] as const;
    });
    if (next !== null) {
      yield* PubSub.publish(changesPubSub, next);
    }
  });

  const refreshUsage = Effect.fn("ManagedServerProvider.refreshUsage")(function* () {
    const { snapshot } = yield* Ref.get(snapshotStateRef);
    if (!canRefreshUsage(snapshot)) return;
    // An in-flight refresh may have read cached usage, so one refresh waits behind it.
    const claim = Symbol();
    const release = Ref.update(usageRefreshQueued, (queued) => (queued === claim ? null : queued));
    const checkUsageLimits = input.checkUsageLimits;
    yield* Effect.uninterruptibleMask((restore) =>
      Ref.modify(usageRefreshQueued, (queued) => [queued !== null, queued ?? claim]).pipe(
        Effect.flatMap((held) =>
          held
            ? Effect.void
            : restore(
                checkUsageLimits
                  ? usageRefreshSemaphore.withPermits(1)(
                      release.pipe(Effect.andThen(applyUsageLimitsProbe(checkUsageLimits))),
                    )
                  : refreshSemaphore.withPermits(1)(
                      release.pipe(
                        Effect.andThen(input.invalidateUsageCache ?? Effect.void),
                        Effect.andThen(input.getSettings),
                        Effect.flatMap((settings) =>
                          applySnapshotBase(settings, { forceRefresh: true }),
                        ),
                      ),
                    ),
              ).pipe(Effect.onInterrupt(() => release)),
        ),
      ),
    );
  });

  const intervalUsageRead = (snapshot: ServerProvider) => {
    if (!snapshot.installed || snapshot.status !== "ready") return undefined;
    if (snapshot.auth.status !== "authenticated") return undefined;
    if (input.recoverUsageOnInterval && snapshot.usageLimits?.unavailable?.reason === "probeFailed")
      return input.checkUsageLimits;
    return snapshot.usageLimits?.windows.length ? input.refreshUsageOnInterval : undefined;
  };

  const needsProviderRefresh = (snapshot: ServerProvider) =>
    input.refreshOnInterval !== false &&
    (typeof input.refreshOnInterval !== "function" || input.refreshOnInterval(snapshot));

  const refreshOnInterval = Effect.fn("ManagedServerProvider.refreshOnInterval")(function* (
    deferFailure: boolean,
  ) {
    const { snapshot } = yield* Ref.get(snapshotStateRef);
    if (!snapshot.enabled) return;
    const usageRead = intervalUsageRead(snapshot);
    if (!usageRead) {
      if (needsProviderRefresh(snapshot)) {
        yield* applySnapshotBase(yield* input.getSettings, { forceRefresh: true, deferFailure });
      }
      return;
    }
    yield* usageRefreshSemaphore.withPermits(1)(applyUsageLimitsProbe(usageRead));
  });

  const hasClientDemand = (instanceId: ServerProvider["instanceId"]) =>
    Effect.all([
      host.shouldRunBackgroundWork({ type: "provider-status" }),
      host.shouldRunBackgroundWork({ type: "provider-status", instanceId }),
    ]).pipe(Effect.map(([generic, instance]) => generic || instance));

  const isRefreshEligible = (snapshot: ServerProvider) =>
    snapshot.enabled &&
    (intervalUsageRead(snapshot) !== undefined || needsProviderRefresh(snapshot));

  const shouldRefreshForClient = Effect.gen(function* () {
    const { snapshot } = yield* Ref.get(snapshotStateRef);
    return isRefreshEligible(snapshot) && (yield* hasClientDemand(snapshot.instanceId));
  });

  const getRefreshInterval =
    input.refreshInterval !== undefined
      ? Effect.succeed(input.refreshInterval)
      : host.settings.get.pipe(
          Effect.map(
            (settings) =>
              resolveServerBackgroundActivitySettings(settings).providerHealthRefreshInterval,
          ),
          Effect.orElseSucceed(() => DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL),
        );

  const getIntervalMs = getRefreshInterval.pipe(
    Effect.map((interval) => Duration.toMillis(Duration.fromInputUnsafe(interval))),
  );

  if (input.refreshInterval === undefined) {
    const serverSettingsChanges = yield* host.settings.subscribe;
    yield* serverSettingsChanges.pipe(
      Stream.map((settings) =>
        Duration.toMillis(
          resolveServerBackgroundActivitySettings(settings).providerHealthRefreshInterval,
        ),
      ),
      Stream.changes,
      Stream.runForEach(() =>
        Queue.offer(refreshIntervalChanges, undefined).pipe(
          Effect.andThen(unattendedWake ? Queue.offer(unattendedWake, undefined) : Effect.void),
          Effect.asVoid,
        ),
      ),
      Effect.forkScoped,
    );
  }

  // A failed check must not end this subscription: the next settings change
  // retries, like the periodic and initial checks below.
  yield* Stream.runForEach(input.streamSettings, (nextSettings) =>
    Effect.asVoid(applySnapshot(nextSettings)).pipe(Effect.ignoreCause({ log: true })),
  ).pipe(Effect.forkScoped);

  yield* Effect.gen(function* () {
    const configuredMs = yield* getIntervalMs;
    const intervalEnabled = configuredMs > 0;
    const clientIntervalMs = unattendedWake
      ? Math.max(MIN_SCHEDULED_REFRESH_INTERVAL_MS, configuredMs)
      : configuredMs;
    const retryAt = intervalEnabled ? yield* Ref.get(recheckAtRef) : undefined;
    const checksBeforeSleep = yield* Ref.get(laterChecksPublishedRef);
    const delayMs =
      retryAt === undefined
        ? intervalEnabled
          ? clientIntervalMs
          : 60_000
        : Math.max(0, retryAt - (yield* Clock.currentTimeMillis));
    const elapsed = yield* Effect.raceFirst(
      Effect.sleep(Duration.millis(delayMs)).pipe(Effect.as(true)),
      Queue.take(refreshIntervalChanges).pipe(Effect.as(false)),
    );
    if (
      !elapsed ||
      (retryAt === undefined && (!intervalEnabled || !(yield* shouldRefreshForClient)))
    )
      return;
    if (retryAt !== undefined && input.waitForPreviousCheck && (yield* shouldRefreshForClient)) {
      yield* input.waitForPreviousCheck;
    }

    yield* refreshSemaphore.withPermits(1)(
      Effect.gen(function* () {
        // A failure or a publication can supersede this tick while it waits for the permit.
        if (
          (yield* Ref.get(recheckAtRef)) !== retryAt ||
          (yield* getIntervalMs) <= 0 ||
          (input.unattendedRefreshInterval &&
            (yield* Ref.get(laterChecksPublishedRef)) !== checksBeforeSleep)
        )
          return;
        const forClient = yield* shouldRefreshForClient;
        // Without a client the unattended timer owns the next check; a held retry would starve it.
        if (!forClient && retryAt !== undefined && input.unattendedRefreshInterval) {
          yield* Ref.set(recheckAtRef, undefined);
          if (unattendedWake) yield* Queue.offer(unattendedWake, undefined);
          return;
        }
        const refresh = forClient ? refreshOnInterval(retryAt === undefined) : Effect.void;
        yield* refresh.pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              // A skipped retry keeps its place without spinning while the probe is busy.
              if (retryAt !== undefined && (yield* Ref.get(recheckAtRef)) === retryAt) {
                yield* Ref.set(
                  recheckAtRef,
                  (yield* Clock.currentTimeMillis) + failedCheckRecheckDelayMs,
                );
              }
            }),
          ),
        );
      }),
    );
  }).pipe(
    Effect.ignoreCause({ log: true }),
    Effect.forever,
    (loop) => (input.delayFirstInterval ? Effect.andThen(Deferred.await(firstCheck), loop) : loop),
    // These checks run for the provider's lifetime and each starts its own trace.
    Effect.updateContext(Context.omit(Tracer.ParentSpan)<never>),
    Effect.forkScoped,
  );

  const unattendedInterval = input.unattendedRefreshInterval;
  if (unattendedWake && unattendedInterval) {
    const getPlan = Effect.gen(function* () {
      const configuredMs = yield* getIntervalMs;
      const { snapshot } = yield* Ref.get(snapshotStateRef);
      const plan =
        configuredMs > 0 && isRefreshEligible(snapshot)
          ? yield* unattendedInterval(snapshot, configuredMs)
          : undefined;
      return { plan, snapshot };
    });
    const hostAllowsUnattendedWork = host.shouldRunUnattendedWork ?? Effect.succeed(true);
    yield* Effect.gen(function* () {
      const { plan, snapshot } = yield* getPlan;
      if (!plan) {
        yield* Queue.take(unattendedWake);
        return;
      }
      const maxJitter = plan.jitter ? Math.floor(Math.min(30_000, plan.intervalMs / 10)) : 0;
      const jitter = maxJitter > 0 ? yield* Random.nextIntBetween(0, maxJitter) : 0;
      const deadline = (intervalMs: number) =>
        Effect.all([Ref.get(unattendedBaseRef), Ref.get(recheckAtRef)]).pipe(
          Effect.map(([base, retryAt]) => Math.max(base + intervalMs + jitter, retryAt ?? 0)),
        );
      const delayMs = (yield* deadline(plan.intervalMs)) - (yield* Clock.currentTimeMillis);
      if (delayMs > 0) {
        const elapsed = yield* Effect.raceFirst(
          Effect.sleep(Duration.millis(delayMs)).pipe(Effect.as(true)),
          Queue.take(unattendedWake).pipe(Effect.as(false)),
        );
        if (!elapsed) return;
      }
      if (!(yield* hostAllowsUnattendedWork)) {
        yield* Ref.set(unattendedBaseRef, yield* Clock.currentTimeMillis);
        return;
      }
      yield* refreshSemaphore.withPermits(1)(
        Effect.gen(function* () {
          const current = yield* getPlan;
          if (
            !current.plan ||
            current.snapshot.checkedAt !== snapshot.checkedAt ||
            (yield* deadline(current.plan.intervalMs)) > (yield* Clock.currentTimeMillis)
          )
            return;
          // A skipped attempt waits a full interval instead of retrying at once.
          yield* Ref.set(unattendedBaseRef, yield* Clock.currentTimeMillis);
          if (!(yield* hostAllowsUnattendedWork)) return;
          // Either timer can confirm a pending failure.
          const deferFailure =
            (yield* Ref.get(recheckAtRef)) === undefined &&
            (yield* hasClientDemand(current.snapshot.instanceId));
          yield* refreshOnInterval(deferFailure).pipe(
            Effect.provideService(UnattendedProviderCheck, true),
          );
        }),
      );
    }).pipe(
      Effect.ignoreCause({ log: true }),
      Effect.forever,
      Effect.updateContext(Context.omit(Tracer.ParentSpan)<never>),
      Effect.forkScoped,
    );
  }

  // The first check must run even with the periodic interval disabled.
  yield* (host.awaitServerReady ?? Effect.void).pipe(
    Effect.andThen(
      Effect.gen(function* () {
        const runFirstCheck = refreshSemaphore.withPermits(1)(
          Effect.gen(function* () {
            const before = yield* Ref.get(snapshotStateRef);
            if (input.waitForPreviousCheck && before.checked) return true;
            yield* applySnapshotBase(yield* Ref.get(settingsRef), { forceRefresh: true });
            return (yield* Ref.get(snapshotStateRef)).checked;
          }),
        );
        while (!(yield* runFirstCheck)) {
          if (!input.waitForPreviousCheck) return;
          yield* input.waitForPreviousCheck;
        }
      }),
    ),
    Effect.ignoreCause({ log: true }),
    Effect.ensuring(Deferred.succeed(firstCheck, undefined)),
    Effect.forkScoped,
  );

  return {
    resolveMaintenance: input.resolveMaintenance,
    clearUsage,
    getSnapshot: Ref.get(snapshotStateRef).pipe(Effect.map((state) => state.snapshot)),
    isAwaitingFirstCheck: Ref.get(snapshotStateRef).pipe(Effect.map((state) => !state.checked)),
    refresh: Ref.get(snapshotStateRef).pipe(
      // Resolving can contact the vendor or spawn its CLI, which a disabled instance must not do.
      Effect.flatMap(({ snapshot }) =>
        snapshot.enabled ? input.resolveMaintenance({ fresh: true }) : Effect.void,
      ),
      Effect.andThen(refreshSnapshot),
      Effect.tapError(Effect.logError),
      Effect.orDie,
    ),
    applyUsageLimits,
    refreshUsage: () => refreshUsage(),
    get streamChanges() {
      return Stream.fromPubSub(changesPubSub);
    },
  };
});
