import { summarizeSubagentStatuses } from "@t3tools/client-runtime/state/subagent-display";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2TurnItemStatus,
  ThreadBranch,
} from "@t3tools/contracts/orchestrationV2";
import { msg, useMessages } from "gt-react";
import { ArrowDownIcon, ArrowUpIcon, ChevronRightIcon } from "lucide-react";
import { type CSSProperties, type ReactNode, useState } from "react";
import { cn } from "../lib/utils";
import { threadRelationshipStatusLabel } from "./chat/ThreadRelationshipIcon";
import { branchTimeScale, formatBranchTime } from "./ThreadBranches.logic";

export interface BranchAgent {
  readonly id: ThreadId;
  readonly title: string;
  readonly created: string;
  readonly status: OrchestrationV2TurnItemStatus;
  readonly active: boolean;
}
export interface BranchRow {
  readonly id: ThreadId;
  readonly parent: ThreadId | null;
  readonly title: string;
  readonly model: string;
  /** The logo of its provider, when the app knows the thread. */
  readonly icon: ReactNode;
  readonly created: string;
  readonly ended: string;
  /** Its turn is still going, also while that waits for the user: the bar has no end yet. */
  readonly running: boolean;
  readonly state: ReactNode;
  readonly tone: "attention" | "failed" | "working" | "open" | "settled";
  readonly agents: readonly BranchAgent[];
  readonly pulls: ThreadBranch["pulls"];
}

/** `h-12`, the row of the wide layout, where connectors reach up to the parent's bar. */
const rowHeight = 48;
const ring =
  "rounded outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring";
const toneColor: Record<BranchRow["tone"], string> = {
  attention: "var(--warning)",
  failed: "var(--destructive)",
  working: "var(--info)",
  open: "var(--foreground)",
  settled: "var(--muted-foreground)",
};
const agentTone = (agent: BranchAgent) =>
  agent.active
    ? toneColor.working
    : agent.status === "failed"
      ? toneColor.failed
      : agent.status === "completed"
        ? "var(--success)"
        : toneColor.settled;
const mix = (color: string, percent: number) =>
  `color-mix(in srgb, ${color} ${percent}%, transparent)`;
/** Deeper rows stay under this level's line, so their titles keep some width. */
const maxLevel = 4;
/** Where the line of a level runs, through the middle of its nodes. */
const railX = (level: number) => 18 + Math.min(level, maxLevel) * 16;
/** Opaque, as the lines of one level overlap. */
const railColor = "color-mix(in srgb, var(--foreground) 32%, var(--background))";
const listRow = `-mx-2 flex w-[calc(100%+1rem)] items-center gap-2 px-2 py-1 text-left hover:bg-muted/60 ${ring}`;
const messageCount = "inline-flex shrink-0 items-center gap-0.5 tabular-nums text-muted-foreground";
const reveal = (row: HTMLDivElement | null) => {
  row?.scrollIntoView({ block: "nearest" });
};
export function BranchTimeline({
  rows,
  messages,
  initial,
  current,
  now,
  open,
}: {
  rows: readonly BranchRow[];
  messages: readonly { sender: ThreadId; receiver: ThreadId; total: number }[];
  /** The thread the view was opened from. */
  initial: ThreadId;
  /** The row of the thread on screen. */
  current: ThreadId | null;
  now: number;
  open: (id: ThreadId) => void;
}) {
  const m = useMessages();
  const positions = new Map(rows.map((row, i) => [row.id, i]));
  // A picked row holds until another thread is on screen, which then takes the details over.
  const [picked, setPicked] = useState({ id: initial, under: current });
  const [finishedOf, setFinishedOf] = useState<ThreadId | null>(null);
  if (picked.under !== current) setPicked({ id: current ?? picked.id, under: current });
  const inspected = positions.has(picked.id) ? picked.id : (current ?? rows[0]!.id);
  const showFinished = finishedOf === inspected;
  const select = (id: ThreadId) => setPicked({ id, under: current });
  const summarize = (agents: readonly BranchAgent[]) =>
    agents.length > 0
      ? summarizeSubagentStatuses(
          agents.map((a) => a.status),
          m,
        )
      : "";

  const detail = rows[positions.get(inspected) ?? 0]!;
  const pulls = detail.pulls.filter((pr) => /^https?:\/\//i.test(pr.url));
  const attentionRows = rows.filter((row) => row.tone === "attention");

  const rootCreated = Date.parse(rows[0]!.created);
  const end = Math.max(now, ...rows.map((r) => Date.parse(r.ended)));
  const first =
    rows.length > 1 ? Math.min(...rows.slice(1).map((r) => Date.parse(r.created))) : rootCreated;
  const start = Math.max(rootCreated, first - (end - first) * 0.07 - 3600000);
  const scale = branchTimeScale(
    start,
    end,
    rows.flatMap((r) => [Date.parse(r.created), Date.parse(r.ended)]),
  );
  /** In percent, with room for the round ends. */
  const x = (time: number) => 1.2 + scale.share(time) * 97.6;

  const lastChild = new Map(rows.map((row) => [row.parent, row.id]));
  /** For each level above a row, whether its line goes on below the row. */
  const rails = new Map<ThreadId, readonly boolean[]>();
  for (const { id, parent } of rows) {
    const goesOn = lastChild.get(parent) !== id;
    rails.set(id, parent === null ? [] : [...(rails.get(parent) ?? []), goesOn]);
  }
  // One left edge for every strip of the narrow layout: the same place is the same time.
  const stripX = railX(Math.max(...[...rails.values()].map((lines) => lines.length))) + 18;
  const [known] = useState(() => new Set(rows.map((row) => row.id)));
  const peers = new Map<ThreadId, { sent: number; received: number }>();
  for (const { sender, receiver, total } of messages) {
    if (sender !== inspected && receiver !== inspected) continue;
    const peer = sender === inspected ? receiver : sender;
    if (!positions.has(peer)) continue;
    const counts = peers.get(peer) ?? { sent: 0, received: 0 };
    counts[sender === inspected ? "sent" : "received"] += total;
    peers.set(peer, counts);
  }
  const messageTotal = [...peers.values()].reduce((sum, p) => sum + p.sent + p.received, 0);
  // Newest first; the server sends them by creation.
  const agents = detail.agents.toReversed();
  const activeAgents = agents.filter((a) => a.active);
  const finishedAgents = agents.filter((a) => !a.active);
  const renderAgent = (a: BranchAgent) => (
    <button key={a.id} type="button" onClick={() => open(a.id)} className={listRow}>
      <span
        aria-hidden
        className="size-1.5 shrink-0 rounded-full"
        style={{ background: agentTone(a) }}
      />
      <span className="min-w-0 flex-1 truncate">{a.title}</span>
      <span className="shrink-0 text-muted-foreground">
        {threadRelationshipStatusLabel(a.status, m)}
      </span>
    </button>
  );

  return (
    <div className="@container flex min-h-0 flex-1 flex-col text-sm">
      {attentionRows.length > 0 && (
        <section
          aria-label={m(msg("Needs you"))}
          className="mx-2 mb-2 max-h-[30%] shrink-0 overflow-auto rounded-lg border border-warning/25 bg-warning/8 p-1"
        >
          <h3 className="px-2 pt-1 pb-0.5 text-xs font-medium text-warning-foreground">
            {m(msg("Needs you"))} · {attentionRows.length}
          </h3>
          {attentionRows.map((row) => (
            <button
              key={row.id}
              type="button"
              onClick={() => open(row.id)}
              className={`flex w-full items-center gap-2 px-2 py-1 text-left hover:bg-warning/12 ${ring}`}
            >
              <span className="min-w-0 flex-1 truncate font-medium">{row.title}</span>
              <span className="shrink-0 text-xs text-muted-foreground">{row.state}</span>
            </button>
          ))}
        </section>
      )}

      <div className="min-h-0 flex-1 overflow-auto">
        <div className="sticky top-0 z-20 flex flex-col gap-0.5 border-b border-border/60 bg-background pt-1 pb-1.5 text-xs text-muted-foreground @[640px]:flex-row @[640px]:items-center @[640px]:gap-0 @[640px]:px-2">
          <span className="px-3 font-medium @[640px]:w-2/5 @[640px]:pr-0 @[640px]:pl-1">
            {m(msg("Threads"))} · {rows.length}
          </span>
          {/* The same edges as the strips below: `mx-2` and `pr-2` of a row. */}
          <div
            className="mr-4 flex flex-1 justify-between gap-2 whitespace-nowrap tabular-nums @[640px]:mr-0 @[640px]:ml-0!"
            style={{ marginLeft: stripX + 8 }}
          >
            {[0, 1 / 3, 2 / 3, 1].map((share) => (
              <span key={share} className={share % 1 === 0 ? "truncate" : "hidden @[640px]:inline"}>
                {formatBranchTime(scale.time(share))}
              </span>
            ))}
          </div>
        </div>

        {rows.map((row, i) => {
          const isCurrent = current === row.id;
          const isInspected = inspected === row.id;
          const color = toneColor[row.tone];
          const lines = rails.get(row.id)!;
          const nodeX = railX(lines.length);
          const left = x(Date.parse(row.created));
          const right = Math.max(left + 0.6, x(row.running ? end : Date.parse(row.ended)));
          const parentIndex = row.parent !== null ? positions.get(row.parent) : undefined;
          const ticks = new Set(
            row.agents.map((a) => Date.parse(a.created)).filter((t) => t >= start),
          );
          const summary = summarize(row.agents);
          return (
            <div
              key={row.id}
              ref={isCurrent ? reveal : null}
              className={cn(
                "relative mx-2 flex h-15 scroll-mt-12 flex-col justify-center rounded-md pr-2 [--node-y:1.125rem] @[640px]:h-12 @[640px]:scroll-mt-8 @[640px]:flex-row @[640px]:items-center @[640px]:pr-0 @[640px]:[--node-y:1.5rem]",
                isCurrent
                  ? "bg-accent ring-1 ring-inset ring-border"
                  : isInspected
                    ? "bg-muted/50"
                    : "hover:bg-muted/50",
                !known.has(row.id) && "motion-safe:animate-step-in",
              )}
            >
              <div
                aria-hidden
                className="pointer-events-none absolute inset-y-0 left-0"
                style={{ "--rail": railColor } as CSSProperties}
              >
                {lines.map(
                  (goesOn, level) =>
                    goesOn && (
                      <span
                        // oxlint-disable-next-line react/no-array-index-key -- the level is its identity
                        key={level}
                        className="absolute inset-y-0 border-l border-(--rail)"
                        style={{ left: railX(level) }}
                      />
                    ),
                )}
                {lines.length > 0 && (
                  <span
                    className="absolute top-0 h-(--node-y) rounded-bl-lg border-b border-l border-(--rail)"
                    style={{
                      left: railX(lines.length - 1),
                      width: nodeX - railX(lines.length - 1),
                    }}
                  />
                )}
                {lastChild.has(row.id) && (
                  <span
                    className="absolute top-(--node-y) bottom-0 border-l border-(--rail)"
                    style={{ left: nodeX }}
                  />
                )}
                <span
                  className="absolute top-(--node-y) flex size-5 -translate-1/2 items-center justify-center rounded-full border bg-background"
                  style={{ left: nodeX, borderColor: mix(color, row.tone === "settled" ? 35 : 70) }}
                >
                  {row.running && (
                    <span
                      className="absolute -inset-px rounded-full motion-safe:animate-status-ping"
                      style={{ background: mix(color, 40) }}
                    />
                  )}
                  {row.icon ?? (
                    <span
                      className="size-1.5 rounded-full"
                      style={{ background: mix(color, 60) }}
                    />
                  )}
                </span>
              </div>
              <div
                style={{ paddingLeft: nodeX + 18 }}
                className="flex min-w-0 flex-col items-start @[640px]:w-2/5 @[640px]:shrink-0 @[640px]:pr-4"
              >
                <div className="flex w-full min-w-0 items-center gap-2">
                  <button
                    type="button"
                    aria-current={isCurrent ? "page" : undefined}
                    onClick={() => open(row.id)}
                    className={cn(
                      "min-w-0 flex-1 truncate text-left font-medium hover:underline",
                      row.tone === "settled" && !isCurrent && "text-secondary-label",
                      ring,
                    )}
                  >
                    {row.title}
                  </button>
                  <span className="max-w-3/5 shrink-0 truncate text-xs text-muted-foreground *:align-bottom">
                    {row.state}
                  </span>
                </div>
                <button
                  type="button"
                  tabIndex={-1} // The bar's button does the same and names the thread.
                  onClick={() => select(row.id)}
                  className={`max-w-full truncate text-left text-xs text-muted-foreground ${ring}`}
                >
                  {row.model}
                  {summary ? ` · ${summary}` : null}
                </button>
              </div>
              <button
                type="button"
                aria-label={`${m(msg("Show details"))} · ${row.title}`}
                aria-pressed={isInspected}
                onClick={() => select(row.id)}
                className={`relative block h-4 shrink-0 @[640px]:ml-0! @[640px]:h-full @[640px]:min-w-0 @[640px]:flex-1 ${ring}`}
                style={{ marginLeft: stripX }}
              >
                {parentIndex !== undefined && (
                  <svg
                    aria-hidden="true"
                    viewBox="0 0 100 48"
                    preserveAspectRatio="none"
                    className="pointer-events-none absolute inset-0 hidden h-full w-full overflow-visible @[640px]:block"
                  >
                    <path
                      d={`M${left - 0.9} ${29 - (i - parentIndex) * rowHeight} V15 Q${left - 0.9} 24 ${left} 24`}
                      fill="none"
                      stroke={color}
                      strokeWidth="1.5"
                      opacity=".35"
                      vectorEffect="non-scaling-stroke"
                    />
                  </svg>
                )}
                <span
                  aria-hidden="true"
                  className="absolute top-1/2 h-1.5 min-w-1.5 -translate-y-1/2 rounded-full @[640px]:h-2.5"
                  style={{
                    left: `${left}%`,
                    width: `${right - left}%`,
                    background: row.running
                      ? `linear-gradient(to right, ${mix(color, 25)}, ${color})`
                      : mix(color, row.tone === "open" || row.tone === "settled" ? 35 : 55),
                  }}
                />
                {/* Not inside the bar: a subagent can start after its owner's last turn ended. */}
                {[...ticks].map((time) => (
                  <span
                    key={time}
                    aria-hidden="true"
                    className="absolute top-1/2 h-1.5 -translate-y-1/2 border-l border-foreground/35 @[640px]:h-2.5"
                    style={{ left: `${x(time)}%` }}
                  />
                ))}
              </button>
            </div>
          );
        })}
      </div>

      <section className="max-h-[40%] shrink-0 overflow-auto border-t bg-muted/25 px-4 pt-3 pb-3">
        <button
          type="button"
          onClick={() => open(detail.id)}
          className={`max-w-full text-left font-semibold wrap-anywhere hover:underline ${ring}`}
        >
          {detail.title}
        </button>
        <div className="mt-0.5 text-xs text-muted-foreground tabular-nums">
          {formatBranchTime(Date.parse(detail.created))}
          {!detail.running && <> – {formatBranchTime(Date.parse(detail.ended))}</>}
        </div>
        {(peers.size > 0 || agents.length > 0 || pulls.length > 0) && (
          <div className="mt-3 grid grid-cols-1 gap-4 text-xs @[640px]:grid-cols-3 @[640px]:gap-5">
            {peers.size > 0 && (
              <div className="min-w-0">
                <h4 className="mb-1 font-medium text-muted-foreground">
                  {m(msg("Messages"))} · {messageTotal}
                </h4>
                {[...peers].map(([id, c]) => (
                  <button key={id} type="button" onClick={() => select(id)} className={listRow}>
                    <span className="min-w-0 flex-1 truncate">
                      {rows[positions.get(id)!]!.title}
                    </span>
                    {c.sent > 0 && (
                      <span className={messageCount}>
                        <ArrowUpIcon role="img" aria-label={m(msg("Sent"))} className="size-3" />
                        {c.sent}
                      </span>
                    )}
                    {c.received > 0 && (
                      <span className={messageCount}>
                        <ArrowDownIcon
                          role="img"
                          aria-label={m(msg("Received"))}
                          className="size-3"
                        />
                        {c.received}
                      </span>
                    )}
                  </button>
                ))}
              </div>
            )}
            {agents.length > 0 && (
              <div className="min-w-0">
                <h4 className="mb-1 font-medium text-muted-foreground">
                  {m(msg("Subagents"))} · {summarize(agents)}
                </h4>
                {activeAgents.map(renderAgent)}
                {finishedAgents.length > 0 && (
                  <>
                    <button
                      type="button"
                      aria-expanded={showFinished}
                      onClick={() => setFinishedOf(showFinished ? null : inspected)}
                      className={`${listRow} text-muted-foreground`}
                    >
                      <ChevronRightIcon
                        aria-hidden
                        className={cn(
                          "-mx-0.75 size-3 shrink-0 transition-transform motion-reduce:transition-none",
                          showFinished && "rotate-90",
                        )}
                      />
                      {showFinished
                        ? m(msg("Hide finished"))
                        : m(msg`Show ${{ count: finishedAgents.length }} finished`)}
                    </button>
                    {showFinished && finishedAgents.map(renderAgent)}
                  </>
                )}
              </div>
            )}
            {pulls.length > 0 && (
              <div className="min-w-0">
                <h4 className="mb-1 font-medium text-muted-foreground">
                  {m(msg("Pull requests"))} · {pulls.length}
                </h4>
                {pulls.map((pr) => (
                  <a
                    key={pr.url}
                    href={pr.url}
                    target="_blank"
                    rel="noreferrer"
                    className={listRow}
                  >
                    <span className="min-w-0 truncate">
                      {pr.repository} #{pr.number}
                    </span>
                  </a>
                ))}
              </div>
            )}
          </div>
        )}
      </section>
    </div>
  );
}
