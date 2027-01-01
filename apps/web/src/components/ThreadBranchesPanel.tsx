import { toServerClock } from "@t3tools/client-runtime/clock";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { createEnvironmentRpcQueryAtomFamily } from "@t3tools/client-runtime/state/runtime";
import { snoozeRemainingLabel, threadWokeAt } from "@t3tools/client-runtime/state/thread-settled";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { ORCHESTRATION_V2_WS_METHODS, type ThreadBranch } from "@t3tools/contracts/orchestrationV2";
import { useNavigate } from "@tanstack/react-router";
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import * as Atom from "effect/reactivity/Atom";
import { T, useGT } from "gt-react";
import { AlarmClockIcon, Maximize2Icon, Minimize2Icon, XIcon } from "lucide-react";
import { type CSSProperties, useState } from "react";

import { useComposerDraftStore } from "../composerDraftStore";
import { connectionAtomRuntime } from "../connection/runtime";
import { useNowMinute } from "../hooks/useNowMinute";
import { RESIZABLE_WIDTH_PROPERTY, useResizableWidth } from "../hooks/useResizableWidth";
import { useRightPanelSheetLayout } from "../hooks/useRightPanelSheetLayout";
import { useShownThreadRouteTarget } from "../hooks/useShownThreadRouteTarget";
import { useViewportSize } from "../hooks/useViewportSize";
import { cn } from "../lib/utils";
import { workspaceAreaProps } from "../lib/workspaceFocus";
import { selectThreadRightPanelState, useRightPanelStore } from "../rightPanelStore";
import { useQuietThreadShells } from "../state/entities";
import { usePagePanelRef } from "../state/pagePanel";
import { useEnvironmentQuery } from "../state/query";
import { environmentShell } from "../state/shell";
import { buildThreadRouteParams } from "../threadRoutes";
import { useUiStateStore } from "../uiStateStore";
import { type BranchRow, BranchTimeline } from "./BranchTimeline";
import { ProviderInstanceIcon } from "./chat/ProviderInstanceIcon";
import { sidebarProviderEntriesAtom } from "./Sidebar";
import { resolveThreadLastVisitedAt } from "./Sidebar.logic";
import { RightPanelResizeHandle } from "./preview/RightPanelResizeHandle";
import {
  RelativeTimeLabel,
  resolveSidebarThreadStatus,
  ThreadTopStatusLabel,
} from "./sidebar/SidebarThreadRow";
import { formatBranchTime, resolveBranchAgent, resolveBranchState } from "./ThreadBranches.logic";
import { closeThreadBranches, useThreadBranchesPanel } from "./threadBranchesPanelStore";
import { THREAD_MAIN_CONTENT_MIN_WIDTH } from "./threadSidebarWidth";
import { Button } from "./ui/button";
import { SharedTooltipTrigger } from "./ui/shared-tooltip";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "./ui/sheet";
import { useCloseMobileSidebarOnOpen, useSidebarVisibility } from "./ui/sidebar";

const MIN_WIDTH = 280;
const DEFAULT_WIDTH = 400;
/** From here on the timeline has its full layout: `@[640px]` in BranchTimeline, and the border. */
const WIDE_WIDTH = 641;
// The chat column alone, and beside T3's own right panel (usePreviewPanelInlineSize).
const CHAT_MIN_WIDTH = 360;
const CHAT_AND_PANEL_MIN_WIDTH = 720;

// A new thread, or a subagent that starts or ends, changes the tree. Nothing else in the shells
// does, and a read walks every thread, so the signal holds through all other updates. It reads the
// server's own list: a family, a search or the settled shelf add threads that are not new.
const treeSignal = Atom.family((environmentId: EnvironmentId) =>
  Atom.make((get) =>
    Option.match(get(environmentShell.stateValueAtom(environmentId)).snapshot, {
      onNone: () => "",
      onSome: ({ threads }) =>
        threads
          .map((thread) =>
            thread.lineage.relationshipToParent === "subagent"
              ? `${thread.id} ${thread.activityRunStatus ?? thread.status}`
              : `${thread.id} ${thread.runningSubagentCount ?? 0}`,
          )
          .join("\n"),
    }),
  ).pipe(Atom.debounce(500)),
);

const branches = createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
  label: "environment-data:thread-branches",
  tag: ORCHESTRATION_V2_WS_METHODS.getThreadBranches,
  staleTimeMs: 0,
  idleTtlMs: 0,
  refreshTrigger: ({ environmentId }) => treeSignal(environmentId),
});

// The page's own corner buttons are fixed to the window's edge, which is now this panel's. They
// follow the panel's left side instead, and the page need not clear the native window controls.
const cornerStyles = `
  @supports (right: anchor(--thread-branches left)) {
    :has(~ [data-workspace-area="branches"]) {
      --workspace-native-controls-inset: 0px;
      --workspace-controls-right: 0.75rem;
    }
    :has(~ [data-workspace-area="branches"]) .fixed {
      --workspace-controls-right: calc(anchor(--thread-branches left) + 0.75rem);
    }
  }`;

const focusOnOpen = (panel: HTMLElement | null) => panel?.focus({ preventScroll: true });

function SnoozedUntil({ until, now }: { until: string; now: string }) {
  const gt = useGT();
  // Without a wake time there is nothing left to count, and the stored date is centuries ahead.
  const date =
    snoozeRemainingLabel(until, { now }) === null ? null : formatBranchTime(Date.parse(until));
  return (
    <span className="inline-flex max-w-full items-center gap-1">
      <AlarmClockIcon aria-hidden className="size-3 shrink-0" />
      <span className="truncate">
        {date === null ? gt({ context: "thread status" })`Snoozed` : gt`Snoozed until ${{ date }}`}
      </span>
    </span>
  );
}

function useBranchRows(
  environmentId: EnvironmentId,
  rows: readonly ThreadBranch[],
  now: string,
): BranchRow[] {
  const gt = useGT();
  const shells = useQuietThreadShells();
  const localVisits = useUiStateStore((state) => state.threadLastVisitedAtById);
  const providers = useAtomValue(sidebarProviderEntriesAtom).get(environmentId);
  const live = new Map<ThreadId, EnvironmentThreadShell>();
  for (const shell of shells) if (shell.environmentId === environmentId) live.set(shell.id, shell);
  return rows.map((branch) => {
    const shell = live.get(branch.id);
    const visited = resolveThreadLastVisitedAt(
      shell?.lastVisitedAt,
      localVisits[scopedThreadKey(scopeThreadRef(environmentId, branch.id))],
    );
    const provider = shell && providers?.get(shell.modelSelection.instanceId);
    const { label, tone } = resolveBranchState(branch, shell, visited, now);
    const { status, topStatus } = shell
      ? resolveSidebarThreadStatus(shell, visited, threadWokeAt(shell, { now }), gt)
      : { status: null, topStatus: null };
    // A run that ends while the panel is open is newer than the tree the server sent.
    const last = shell?.latestRun?.completedAt;
    const ended = last && Date.parse(last) > Date.parse(branch.updated) ? last : branch.updated;
    return {
      id: branch.id,
      parent: branch.parent,
      title: shell?.title ?? branch.title,
      model: shell?.modelSelection.model ?? branch.model,
      icon: provider ? (
        <ProviderInstanceIcon
          driverKind={provider.driverKind}
          displayName={provider.displayName}
          acpRegistryAgentId={provider.acpRegistryAgentId}
          acpRegistryIconUrl={provider.acpRegistryIconUrl}
          iconClassName="size-3"
        />
      ) : null,
      created: branch.created,
      ended,
      running: tone === "working" || (shell?.latestRun != null && last === null),
      tone,
      state:
        label === "snoozed" && shell?.snoozedUntil ? (
          <SnoozedUntil until={shell.snoozedUntil} now={now} />
        ) : label === "settled" ? (
          gt({ context: "thread status" })`Settled`
        ) : label === "archived" ? (
          gt`Archived`
        ) : shell && status && topStatus ? (
          <ThreadTopStatusLabel topStatus={topStatus} status={status} thread={shell} />
        ) : (
          <RelativeTimeLabel timestamp={ended} />
        ),
      agents: branch.agents.map((agent) => resolveBranchAgent(agent, live.get(agent.id)?.source)),
      pulls: branch.pulls,
    };
  });
}

function BranchesBody({
  thread,
  current,
  open,
}: {
  thread: ScopedThreadRef;
  current: ThreadId | null;
  open: (id: ThreadId) => void;
}) {
  const { environmentId, threadId } = thread;
  const minute = `${useNowMinute()}:00.000Z`;
  const { data, error, refresh } = useEnvironmentQuery(
    branches({ environmentId, input: { threadId } }),
  );
  const rows = useBranchRows(environmentId, data?.rows ?? [], minute);
  // A subagent has no row of its own; the thread that runs it stands for it.
  const shown = rows.find(
    (row) => row.id === current || row.agents.some((agent) => agent.id === current),
  );
  return (
    <>
      {error !== null && (
        <div role="alert" className="flex items-center gap-2 px-3 pb-2 text-xs">
          <span className="min-w-0 flex-1 text-destructive-foreground">{error}</span>
          <Button size="xs" variant="outline" onClick={refresh}>
            <T>Retry</T>
          </Button>
        </div>
      )}
      {rows.length > 0 ? (
        <BranchTimeline
          key={scopedThreadKey(thread)}
          rows={rows}
          messages={data?.messages ?? []}
          initial={threadId}
          current={shown?.id ?? null}
          now={toServerClock(environmentId, Date.parse(minute))}
          open={open}
        />
      ) : error === null ? (
        <p className="px-3 text-sm text-muted-foreground">
          {data ? <T>This thread has no branches.</T> : <T>Loading…</T>}
        </p>
      ) : null}
    </>
  );
}

/** The launch tree of one thread, docked beside every page so it stays while threads change. */
export function ThreadBranchesPanel({ sidebarWidth }: { sidebarWidth: number }) {
  const request = useThreadBranchesPanel((state) => state.request);
  return request && <OpenPanel request={request} sidebarWidth={sidebarWidth} />;
}

function OpenPanel({
  request,
  sidebarWidth,
}: {
  request: { readonly thread: ScopedThreadRef };
  sidebarWidth: number;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const { shownTarget, modalOpen } = useShownThreadRouteTarget();
  const draft = useComposerDraftStore((state) =>
    shownTarget?.kind === "draft" ? state.getDraftSession(shownTarget.draftId) : null,
  );
  const shownRef =
    shownTarget?.kind === "server"
      ? shownTarget.threadRef
      : draft && (draft.promotedTo ?? scopeThreadRef(draft.environmentId, draft.threadId));
  const pagePanelRef = usePagePanelRef();
  const panelOpen = useRightPanelStore(
    (state) => selectThreadRightPanelState(state.byThreadKey, shownRef ?? pagePanelRef).isOpen,
  );
  const narrowWindow = useRightPanelSheetLayout();
  const sidebarVisible = useSidebarVisibility();
  const space = useViewportSize().width - (sidebarVisible ? sidebarWidth : 0);
  const maxWidth = space - (panelOpen ? CHAT_AND_PANEL_MIN_WIDTH : CHAT_MIN_WIDTH);
  const fits = !narrowWindow && maxWidth >= MIN_WIDTH;
  // A docked panel that loses its room steps aside until there is room again. Only a request made
  // without room opens as a sheet, which covers the page.
  const [docked, setDocked] = useState<object | null>(null);
  if (fits && docked !== request) setDocked(request);
  const sheet = !fits && docked !== request;
  useCloseMobileSidebarOnOpen(sheet);
  const { width, setWidth, handlers } = useResizableWidth({
    storageKey: "t3code:thread-branches-width",
    defaultWidth: Math.min(DEFAULT_WIDTH, Math.max(MIN_WIDTH, maxWidth)),
    minWidth: MIN_WIDTH,
    maxWidth: Math.max(MIN_WIDTH, maxWidth),
    softMaxWidth: Math.max(MIN_WIDTH, panelOpen ? maxWidth : space - THREAD_MAIN_CONTENT_MIN_WIDTH),
    edge: "left",
  });
  const title = gt`Thread branches`;
  const wide = width >= WIDE_WIDTH;
  const sizeLabel = wide ? gt`Narrow panel` : gt`Widen panel`;
  const { thread } = request;

  const body = (
    <BranchesBody
      thread={thread}
      current={shownRef?.environmentId === thread.environmentId ? shownRef.threadId : null}
      open={(threadId) => {
        if (sheet) closeThreadBranches(); // The sheet covers the page it just opened.
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(scopeThreadRef(thread.environmentId, threadId)),
        });
      }}
    />
  );
  if (sheet) {
    return modalOpen ? null : (
      <Sheet
        open
        onOpenChange={(open) => {
          if (!open) closeThreadBranches();
        }}
      >
        {/* Below the page's corner buttons, which stay above every sheet. */}
        <SheetPopup
          side="right"
          className="mt-(--workspace-topbar-height) max-h-[calc(100%-var(--workspace-topbar-height))] w-[min(92vw,28rem)] max-w-none"
        >
          <SheetHeader>
            <SheetTitle>{title}</SheetTitle>
          </SheetHeader>
          <div className="flex min-h-0 flex-1 flex-col bg-background">{body}</div>
        </SheetPopup>
      </Sheet>
    );
  }
  return (
    <aside
      {...workspaceAreaProps("branches", 6, title)}
      ref={focusOnOpen}
      className={cn(
        "relative h-full min-h-0 shrink-0 flex-col border-l border-border bg-background outline-none",
        fits ? "flex" : "hidden",
      )}
      style={
        {
          [RESIZABLE_WIDTH_PROPERTY]: `${width}px`,
          width: `var(${RESIZABLE_WIDTH_PROPERTY})`,
          anchorName: "--thread-branches",
        } as CSSProperties
      }
      onKeyDown={(event) => {
        if (event.key !== "Escape" || event.defaultPrevented) return;
        event.preventDefault();
        event.stopPropagation();
        closeThreadBranches();
      }}
    >
      {fits && <style>{cornerStyles}</style>}
      <RightPanelResizeHandle
        handlers={handlers}
        label={gt`Resize thread branches`}
        tabIndex={0}
        aria-valuenow={width}
        aria-valuemin={MIN_WIDTH}
        aria-valuemax={maxWidth}
        onKeyDown={(event) => {
          const step = event.key === "ArrowLeft" ? 16 : event.key === "ArrowRight" ? -16 : 0;
          if (step === 0 || event.altKey || event.ctrlKey || event.metaKey) return;
          event.preventDefault();
          event.stopPropagation();
          setWidth(width + step);
        }}
      />
      <header className="drag-region flex h-(--workspace-topbar-height) shrink-0 items-center gap-1 pr-2 pl-3 wco:pr-(--workspace-native-controls-inset)">
        <h2 className="min-w-0 flex-1 truncate text-sm font-medium">{title}</h2>
        {(wide || maxWidth >= WIDE_WIDTH) && (
          <SharedTooltipTrigger
            render={
              <Button
                size="icon-xs"
                variant="ghost-muted"
                aria-label={sizeLabel}
                onClick={() => setWidth(wide ? DEFAULT_WIDTH : maxWidth)}
              />
            }
            label={sizeLabel}
          >
            {wide ? <Minimize2Icon /> : <Maximize2Icon />}
          </SharedTooltipTrigger>
        )}
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost-muted"
              aria-label={gt`Close thread branches`}
              onClick={closeThreadBranches}
            />
          }
          label={gt`Close thread branches`}
        >
          <XIcon />
        </SharedTooltipTrigger>
      </header>
      {fits && body}
    </aside>
  );
}
