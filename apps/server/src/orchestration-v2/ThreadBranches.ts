import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadBranch } from "@t3tools/contracts/orchestrationV2";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

const decodePulls = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Array(
      Schema.Struct({
        repository: Schema.String,
        number: Schema.Number,
        url: Schema.String,
        source: Schema.optionalKey(Schema.String),
      }),
    ),
  ),
);
const encodeIds = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(ThreadId)));

interface Origin {
  id: ThreadId;
  title: string;
  created: string;
  /** The thread whose view holds this subagent or side chat. */
  owner: ThreadId | null;
  subagent: number;
  launcher: ThreadId | null;
}

// A launch from inside a subagent or side chat belongs to the outermost thread, the one the
// sidebar lists. A fork starts its own tree: it continues a conversation, nobody launched it.
function orderBranches(origins: readonly Origin[], selected: ThreadId) {
  const byId = new Map(origins.map((row) => [row.id, row]));
  function root(id: ThreadId, parents: (row: Origin) => ThreadId | null) {
    const seen = new Set<ThreadId>();
    let row = byId.get(id);
    while (row && !seen.has(row.id)) {
      seen.add(row.id);
      const next = parents(row);
      if (!next) return row.id;
      row = byId.get(next);
    }
    return null;
  }
  const owner = (id: ThreadId) => root(id, (row) => row.owner);
  const parents = new Map<ThreadId, ThreadId>();
  const children = new Map<ThreadId, ThreadId[]>();
  const agents = new Map<ThreadId, Origin[]>();
  for (const row of origins) {
    if (row.owner) {
      const id = row.subagent ? owner(row.id) : null;
      if (id) {
        if (!agents.has(id)) agents.set(id, []);
        agents.get(id)?.push(row);
      }
    } else if (row.launcher) {
      const id = owner(row.launcher);
      if (!id || id === row.id) continue;
      parents.set(row.id, id);
      if (!children.has(id)) children.set(id, []);
      children.get(id)?.push(row.id);
    }
  }
  const start = owner(selected);
  const first = start && root(start, (row) => parents.get(row.id) ?? null);
  const stack = first ? [first] : [];
  const order: ThreadId[] = [];
  // Input is oldest first. A stack places newer siblings nearest their parent.
  while (stack.length) {
    const id = stack.pop()!;
    order.push(id);
    stack.push(...(children.get(id) ?? []));
  }
  return { order, agents, parents, byId, owner };
}

const readTree = Effect.fn("readThreadBranches")(function* (
  sql: SqlClient.SqlClient,
  selected: ThreadId,
) {
  // A captain that takes a thread over, here or on a linked machine, did not launch it.
  const origins = yield* sql<Origin>`
    SELECT t.thread_id AS id, t.title, t.created_at AS created,
      json_extract(t.payload_json, t.lineage || '.relationshipToParent') IS 'subagent' AS subagent,
      CASE WHEN json_extract(t.payload_json, t.lineage || '.relationshipToParent') IS 'subagent'
        OR json_extract(t.payload_json, t.lineage || '.sideChat') IS 1
      THEN json_extract(t.payload_json, t.lineage || '.parentThreadId') END AS owner,
      CASE WHEN json_extract(t.payload_json, t.lineage || '.relationshipToParent') IS NULL
        AND json_extract(t.payload_json, t.lineage || '.workflowStep') IS NOT 1
        AND (json_extract(t.payload_json, '$.delegatedFrom') IS NULL
          OR json_extract(t.payload_json, '$.delegatedFrom.claimId') IS NOT NULL)
        AND json_extract(t.payload_json, '$.launchedFrom.environmentId') IS NULL
      THEN coalesce(json_extract(t.payload_json, '$.launchedFrom.threadId'), (
        SELECT CASE WHEN json_valid(m.payload_json)
          THEN json_extract(m.payload_json, '$.senderThreadId') END
        FROM orchestration_v2_projection_messages m
        WHERE m.thread_id = t.thread_id AND m.role = 'user'
        ORDER BY m.created_at, m.message_id LIMIT 1
      )) END AS launcher
    FROM (
      SELECT thread_id, project_id, title, created_at, deleted_at, payload_json,
        CASE WHEN json_type(payload_json, '$.takenOver.lineage') = 'object'
          THEN '$.takenOver.lineage' ELSE '$.lineage' END AS lineage
      FROM orchestration_v2_projection_threads WHERE json_valid(payload_json)
    ) t
    JOIN projection_projects p ON p.project_id = t.project_id AND p.deleted_at IS NULL
    WHERE t.deleted_at IS NULL
    ORDER BY t.created_at, t.thread_id`;
  const { order, agents, parents, byId, owner } = orderBranches(origins, selected);
  // A thread alone is a tree once it has subagents.
  if (order.length < 2 && !order.some((id) => agents.has(id))) return { rows: [], messages: [] };
  // The bar ends at the last run: updated_at also moves when a thread is settled or renamed.
  const details = yield* sql<{
    id: ThreadId;
    updated: string;
    model: string;
    settled: number;
    archived: number;
  }>`
    SELECT t.thread_id AS id,
      coalesce((
        SELECT max(max(r.requested_at, coalesce(r.completed_at, r.requested_at)))
        FROM orchestration_v2_projection_runs r WHERE r.thread_id = t.thread_id
      ), t.created_at) AS updated,
      coalesce(json_extract(t.payload_json, '$.modelSelection.model'), t.default_provider) AS model,
      json_extract(t.payload_json, '$.settledAt') IS NOT NULL AS settled,
      t.archived_at IS NOT NULL AS archived
    FROM orchestration_v2_projection_threads t WHERE t.thread_id IN ${sql.in(order)}`;
  const byDetail = new Map(details.map((row) => [row.id, row]));
  const members = yield* encodeIds(
    order.flatMap((id) => [id, ...(agents.get(id) ?? []).map((agent) => agent.id)]),
  );
  // One unreadable payload must not hide the tree.
  const readable = sql.literal("CASE WHEN json_valid(payload_json) THEN payload_json END");

  // A follow-up adds a record for the same child, and a prompt typed into the child only a run.
  // The latest start holds the status, but a task at work wins, as in the thread relationships of
  // the client. A record also changes when its result is read, so updated_at does not order them.
  // A queued message that is held, or left the queue before it ran, is no run of the child.
  const states = yield* sql<{ id: ThreadId; status: string; started: string; recorded: string }>`
    SELECT child_thread_id AS id,
      CASE WHEN status = 'idle' AND json_extract(${readable}, '$.parked') THEN 'waiting'
        ELSE status END AS status,
      coalesce(started_at, updated_at) AS started,
      coalesce(completed_at, updated_at) AS recorded, subagent_id AS source
    FROM orchestration_v2_projection_subagents
    WHERE child_thread_id IN (SELECT value FROM json_each(${members}))
    UNION ALL
    SELECT thread_id, status, max(requested_at), requested_at, run_id
    FROM orchestration_v2_projection_runs
    WHERE thread_id IN (SELECT value FROM json_each(${members}))
      AND NOT (status = 'cancelled' AND json_extract(${readable}, '$.startedAt') IS NULL)
      AND NOT (status = 'queued' AND json_extract(${readable}, '$.queueHeld') IS 1)
    GROUP BY thread_id
    ORDER BY started, source`;
  const atWork = (status: string) => status === "running" || status === "waiting";
  const byState = new Map<ThreadId, (typeof states)[number]>();
  for (const state of states) {
    const known = byState.get(state.id);
    if (!known || atWork(state.status) || !atWork(known.status)) byState.set(state.id, state);
  }
  const linked = yield* sql<{ id: ThreadId; pulls: string }>`
    SELECT thread_id AS id, json_extract(payload_json, '$.pullRequests') AS pulls
    FROM orchestration_v2_projection_threads
    WHERE thread_id IN (SELECT value FROM json_each(${members}))
      AND json_array_length(payload_json, '$.pullRequests') > 0`;
  const pulls = new Map<ThreadId, Map<string, ThreadBranch["pulls"][number]>>();
  for (const row of linked) {
    // One unreadable link list must not hide the tree.
    const links = yield* decodePulls(row.pulls).pipe(Effect.orElseSucceed(() => []));
    const id = owner(row.id)!;
    const known = pulls.get(id) ?? new Map<string, ThreadBranch["pulls"][number]>();
    pulls.set(id, known);
    for (const { url, repository, number, source } of links) {
      if (source !== "stack-dismissed") known.set(url, { url, repository, number });
    }
  }
  const rows = order.map((id): ThreadBranch => {
    const { title, created } = byId.get(id)!;
    const detail = byDetail.get(id)!;
    return {
      id,
      title,
      created,
      parent: parents.get(id) ?? null,
      updated: detail.updated,
      model: detail.model,
      settled: !!detail.settled,
      archived: !!detail.archived,
      agents: (agents.get(id) ?? []).map(({ id, title, created }) => ({
        id,
        title,
        created,
        status: byState.get(id)?.status ?? "idle",
        recorded: byState.get(id)?.recorded ?? created,
      })),
      pulls: [...(pulls.get(id)?.values() ?? [])],
    };
  });
  // Count exchanges only within this tree, and never send message bodies. Messages addressed to a
  // subagent stay out: they come from its own thread, and a tree can hold thousands of subagents.
  const sent = yield* sql<{ sender: ThreadId; receiver: ThreadId; total: number }>`
    SELECT CASE WHEN json_valid(payload_json)
        THEN json_extract(payload_json, '$.senderThreadId') END AS sender,
      thread_id AS receiver, count(*) AS total
    FROM orchestration_v2_projection_messages
    WHERE thread_id IN ${sql.in(order)} AND role = 'user'
    GROUP BY 1, 2 HAVING sender IS NOT NULL ORDER BY min(created_at)`;
  const messages = new Map<string, { sender: ThreadId; receiver: ThreadId; total: number }>();
  for (const { sender: author, receiver, total } of sent) {
    const sender = owner(author);
    if (!sender || sender === receiver || !byDetail.has(sender)) continue;
    const key = `${sender}\0${receiver}`;
    messages.set(key, { sender, receiver, total: total + (messages.get(key)?.total ?? 0) });
  }
  return { rows, messages: [...messages.values()] };
});

/** The whole launch tree around `selected`, root first, or no rows when it has no branches. */
export const readThreadBranches = (sql: SqlClient.SqlClient, selected: ThreadId) =>
  sql.withTransaction(readTree(sql, selected)).pipe(NodeSqliteClient.readOnly);
