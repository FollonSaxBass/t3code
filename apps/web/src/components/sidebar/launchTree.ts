import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";

export type LaunchRow = Pick<
  EnvironmentThreadShell,
  "id" | "environmentId" | "launcherThreadId" | "group"
>;
const key = (row: LaunchRow, id = row.id) => scopedThreadKey(scopeThreadRef(row.environmentId, id));

/** Keep the section's group positions and sibling order. Hidden launchers contribute no depth. */
export function sidebarLaunchTree<T extends LaunchRow>(
  loaded: readonly T[],
  sections: readonly (readonly T[])[],
) {
  const parent = new Map<string, string>();
  const depth = new Map<string, number>();
  const leads = new Map<string, string>();
  const branches = new Set<string>();
  // Only a missing launcher requires looking beyond the visible rows.
  let origins: Map<string, string> | undefined;
  const previous = (id: string) => {
    if (!origins) {
      origins = new Map();
      for (const row of loaded) {
        if (row.launcherThreadId) origins.set(key(row), key(row, row.launcherThreadId));
      }
    }
    return origins.get(id);
  };
  const order = (rows: readonly T[]) => {
    if (!rows.some((row) => row.group && row.launcherThreadId)) return rows;
    const listed = new Map<string, T>();
    for (const row of rows) if (row.group) listed.set(key(row), row);
    const children = new Map<string, T[]>();
    for (const row of listed.values()) {
      if (!row.launcherThreadId) continue;
      const id = key(row);
      const seen = new Set([id]);
      let ancestor: string | undefined = key(row, row.launcherThreadId);
      while (ancestor && !seen.has(ancestor)) {
        seen.add(ancestor);
        if (listed.get(ancestor)?.group?.id === row.group?.id) {
          parent.set(id, ancestor);
          break;
        }
        ancestor = previous(ancestor);
      }
    }
    // Break malformed cycles before traversal so a component never leaves its group.
    const checked = new Set<string>();
    for (const id of listed.keys()) {
      if (checked.has(id)) continue;
      const path = new Set<string>();
      let current: string | undefined = id;
      while (current && !checked.has(current)) {
        if (path.has(current)) {
          parent.delete(current);
          break;
        }
        path.add(current);
        current = parent.get(current);
      }
      for (const member of path) checked.add(member);
    }
    for (const [id, row] of listed) {
      const owner = parent.get(id);
      if (!owner) continue;
      branches.add(owner);
      const siblings = children.get(owner);
      if (siblings) siblings.push(row);
      else children.set(owner, [row]);
    }
    const result: T[] = [];
    const visit = (root: T) => {
      const stack = [root];
      while (stack.length) {
        const row = stack.pop()!;
        const id = key(row);
        if (depth.has(id)) continue;
        const owner = parent.get(id);
        depth.set(id, owner === undefined ? 0 : (depth.get(owner) ?? -1) + 1);
        result.push(row);
        const next = children.get(id);
        if (next) for (let i = next.length - 1; i >= 0; i--) stack.push(next[i]!);
      }
    };
    for (const row of rows) {
      if (!row.group) result.push(row);
      else if (!parent.has(key(row))) visit(row);
    }
    // A group occupies the same slots as before, but its displayed root may not hold its key.
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!;
      if (row.group && rows[i - 1]?.group?.id !== row.group.id && row !== result[i]) {
        leads.set(key(result[i]!), key(row));
      }
    }
    return result;
  };
  return { loaded, stored: sections, ordered: sections.map(order), depth, branches, parent, leads };
}

/**
 * Maps a drop on the displayed rows to the stored order, where a thread can list apart from its
 * launcher. `stored` is the target section. A thread moves among those that share its launcher in
 * the group it ends in; with no launcher there it is a root, even beside a grandchild. Null when
 * nothing would move.
 */
export function launchDropBounds(
  tree: Pick<ReturnType<typeof sidebarLaunchTree>, "leads" | "loaded" | "parent">,
  stored: readonly LaunchRow[],
  active: string,
  bounds: { readonly before: string | null; readonly after: string | null },
  target: {
    readonly group: string | null;
    readonly above?: readonly string[];
    readonly floor?: string | null;
  },
  keysById: ReadonlyMap<string, string | null | undefined>,
) {
  const { above, group } = target;
  // Other groups are bounded by the thread that holds their place.
  const lead = (id: string | null) => (id === null ? null : (tree.leads.get(id) ?? id));
  if (!above) return { bounds: { before: lead(bounds.before), after: lead(bounds.after) } };
  const members = stored.filter((row) => row.group?.id === group);
  const others = members.map((row) => key(row)).filter((id) => id !== active);
  // The launchers as they will be once the thread is in the group.
  const joined = (row: LaunchRow) =>
    key(row) === active ? { ...row, group: members[0]?.group } : row;
  const loaded = tree.loaded.map(joined);
  const { parent } = sidebarLaunchTree(loaded, [
    loaded.filter((row) => row.group?.id === group && [active, ...others].includes(key(row))),
  ]);
  if (parent.size === 0)
    return { bounds: { ...bounds, before: above.length ? bounds.before : lead(bounds.before) } };
  const sharesLauncher = (id: string) => parent.get(id) === parent.get(active);
  const siblings = others.filter(sharesLauncher);
  const index = siblings.filter((id) => above.includes(id)).length;
  const own = members
    .map((row) => key(row))
    .filter(sharesLauncher)
    .indexOf(active);
  if (own === index) return null;
  const after = siblings[index] ?? null;
  // The members stored above the new place. Ahead of every sibling, those with no key can stay below.
  const head =
    index > 0
      ? others.slice(0, others.indexOf(siblings[index - 1]!) + 1)
      : others
          .slice(0, after === null ? 0 : others.indexOf(after))
          .filter((id) => keysById.get(id));
  return {
    above: head,
    bounds: { before: head.at(-1) ?? lead(target.floor ?? null), after },
    exact: true,
  };
}
