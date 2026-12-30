import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadBranch } from "@t3tools/contracts/orchestrationV2";
import { msg, useMessages } from "gt-react";
import { useState } from "react";
import { threadRelationshipStatusLabel } from "./chat/ThreadRelationshipIcon";

function revealSelected(row: HTMLDivElement | null) {
  row?.scrollIntoView({ block: "nearest" });
}

const rowHeight = 48;
const date = (time: number) =>
  new Date(time).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });

export function BranchTimeline({
  rows,
  messages,
  shells,
  initial,
  open,
}: {
  rows: readonly ThreadBranch[];
  messages: readonly { sender: ThreadId; receiver: ThreadId; total: number }[];
  shells: readonly Pick<
    EnvironmentThreadShell,
    "id" | "title" | "runtime" | "latestRun" | "modelSelection"
  >[];
  initial: ThreadId;
  open: (id: ThreadId) => void;
}) {
  const m = useMessages();
  const [selected, select] = useState(() =>
    // A subagent or side chat has no row of its own.
    rows.some((row) => row.id === initial) ? initial : rows[0]!.id,
  );
  const [openedAt] = useState(Date.now);
  const live = new Map(shells.map((shell) => [shell.id, shell]));
  const positions = new Map(rows.map((row, i) => [row.id, i]));
  const title = (id: ThreadId) => live.get(id)?.title ?? rows[positions.get(id) ?? 0]!.title;
  const detail = rows[positions.get(selected) ?? 0]!;
  const pulls = detail.pulls.filter((pr) => /^https?:\/\//i.test(pr.url));
  const end = Math.max(openedAt, ...rows.map((row) => Date.parse(row.updated)));
  const first = Math.min(...rows.slice(1).map((row) => Date.parse(row.created)));
  const start = Math.max(Date.parse(rows[0]!.created), first - (end - first) * 0.07 - 3600000);
  const x = (time: string) =>
    12 + Math.min(1, Math.max(0, Date.parse(time) - start) / Math.max(1, end - start)) * 976;
  // A run that ends while the dialog is open is newer than the tree the server sent.
  const lastWork = (row: ThreadBranch) => {
    const ended = live.get(row.id)?.latestRun?.completedAt;
    return ended && Date.parse(ended) > Date.parse(row.updated) ? ended : row.updated;
  };
  const depths = new Map<ThreadId, number>();
  const peers = new Map<ThreadId, { sent: number; received: number }>();
  for (const { sender, receiver, total } of messages) {
    if (sender !== selected && receiver !== selected) continue;
    const peer = sender === selected ? receiver : sender;
    const counts = peers.get(peer) ?? { sent: 0, received: 0 };
    counts[sender === selected ? "sent" : "received"] += total;
    peers.set(peer, counts);
  }
  return (
    <div className="min-w-0 overflow-auto text-sm">
      <div className="overflow-auto max-h-[52vh]">
        <div className="min-w-[670px]">
          <div className="sticky top-0 z-10 flex items-center bg-background pb-2 text-xs text-muted-foreground">
            <span className="w-1/3 pl-2">
              {m(msg("Threads"))} · {rows.length}
            </span>
            <div className="flex flex-1 justify-between">
              {[0, 1, 2, 3].map((i) => (
                <span key={i}>{date(start + ((end - start) * i) / 3)}</span>
              ))}
            </div>
          </div>
          {rows.map((row, i) => {
            const shell = live.get(row.id);
            const status =
              shell?.runtime?.status ??
              shell?.latestRun?.status ??
              (row.settled ? "completed" : "idle");
            const active = ["running", "starting", "preparing", "queued", "waiting"].includes(
              status,
            );
            const color =
              status === "waiting"
                ? "var(--warning)"
                : status === "failed"
                  ? "var(--destructive)"
                  : active
                    ? "var(--success)"
                    : row.settled
                      ? "var(--muted-foreground)"
                      : "var(--info)";
            const depth = row.parent ? (depths.get(row.parent) ?? 0) + 1 : 0;
            depths.set(row.id, depth);
            const left = x(row.created);
            const right = active ? 988 : Math.max(left + 6, x(lastWork(row)));
            const parent = row.parent && positions.get(row.parent);
            return (
              <div
                key={row.id}
                ref={selected === row.id ? revealSelected : null}
                className={`flex scroll-mt-7 items-center rounded-md hover:bg-muted/60 ${selected === row.id ? "bg-info/10 ring-1 ring-inset ring-info/40" : ""}`}
                style={{ height: rowHeight }}
              >
                <div
                  className="flex w-1/3 min-w-0 flex-col items-start pr-3"
                  style={{ paddingLeft: 8 + Math.min(depth, 6) * 14 }}
                >
                  <button
                    type="button"
                    className="max-w-full truncate font-medium hover:underline"
                    onClick={() => open(row.id)}
                  >
                    {title(row.id)}
                  </button>
                  <button
                    type="button"
                    className="max-w-full truncate text-xs text-muted-foreground"
                    onClick={() => select(row.id)}
                  >
                    {threadRelationshipStatusLabel(status, m)} ·{" "}
                    {shell?.modelSelection.model ?? row.model}
                  </button>
                </div>
                <button
                  type="button"
                  aria-label={m(msg("Show details")) + " · " + title(row.id)}
                  aria-pressed={selected === row.id}
                  className="h-full min-w-0 flex-1"
                  onClick={() => select(row.id)}
                >
                  <svg
                    aria-hidden="true"
                    viewBox="0 0 1000 48"
                    preserveAspectRatio="none"
                    className="h-full w-full overflow-visible"
                    style={{ color }}
                  >
                    {typeof parent === "number" && (
                      <path
                        d={`M${left - 8} ${29 - (i - parent) * rowHeight} V16 Q${left - 8} 24 ${left} 24`}
                        fill="none"
                        stroke="currentColor"
                        strokeWidth="1.5"
                        vectorEffect="non-scaling-stroke"
                        pointerEvents="none"
                      />
                    )}
                    <rect
                      x={left}
                      y="18"
                      height="12"
                      rx="6"
                      width={right - left}
                      fill="currentColor"
                      opacity=".32"
                    />
                    <path
                      d={row.agents
                        .filter((agent) => Date.parse(agent.created) >= start)
                        .map((agent) => `M${x(agent.created)} 17v14`)
                        .join("")}
                      stroke="currentColor"
                      strokeWidth="2"
                      vectorEffect="non-scaling-stroke"
                    />
                    {active && (
                      <path
                        d={`M${right} 24h0`}
                        stroke="currentColor"
                        strokeWidth="9"
                        strokeLinecap="round"
                        vectorEffect="non-scaling-stroke"
                      />
                    )}
                  </svg>
                </button>
              </div>
            );
          })}
        </div>
      </div>
      <div className="mt-3 max-h-[24vh] overflow-auto border-t pt-3">
        <button
          type="button"
          className="font-semibold hover:underline"
          onClick={() => open(detail.id)}
        >
          {title(detail.id)}
        </button>
        <div className="my-1 text-xs text-muted-foreground">
          {date(Date.parse(detail.created))} – {date(Date.parse(lastWork(detail)))}
        </div>
        <div className="mt-3 grid sm:grid-cols-3 gap-5 text-xs">
          <div>
            <h4 className="mb-2 font-medium text-muted-foreground">
              {m(msg("Messages"))} ·{" "}
              {[...peers.values()].reduce((sum, p) => sum + p.sent + p.received, 0)}
            </h4>
            {[...peers].map(([id, count]) => (
              <button
                type="button"
                key={id}
                className="block max-w-full truncate py-0.5 hover:underline"
                onClick={() => select(id)}
              >
                <span className="mr-3 tabular-nums text-muted-foreground">
                  ↑{count.sent} ↓{count.received}
                </span>
                {title(id)}
              </button>
            ))}
          </div>
          <div>
            <h4 className="mb-2 font-medium text-muted-foreground">
              {m(msg("Subagents"))} · {detail.agents.length}
            </h4>
            {detail.agents
              .slice()
              .reverse()
              .map((agent) => (
                <button
                  type="button"
                  key={agent.id}
                  className="block max-w-full truncate py-0.5 hover:underline"
                  onClick={() => open(agent.id)}
                >
                  {agent.title}
                </button>
              ))}
          </div>
          <div>
            <h4 className="mb-2 font-medium text-muted-foreground">
              {m(msg("Pull requests"))} · {pulls.length}
            </h4>
            {pulls.map((pr) => (
              <a
                key={pr.url}
                className="block truncate py-0.5 hover:underline"
                href={pr.url}
                target="_blank"
                rel="noreferrer"
              >
                {pr.repository} #{pr.number}
              </a>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
