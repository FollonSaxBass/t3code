import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";

import {
  dropFromGroup,
  splitGroupBounds,
  type resolveSidebarDropTarget,
  type SidebarSection,
} from "../Sidebar.logic";
import { launchDropBounds, type LaunchRow, type sidebarLaunchTree } from "./launchTree";

type DropTarget = NonNullable<ReturnType<typeof resolveSidebarDropTarget>>;

/**
 * Maps a drop on the displayed rows to the stored order that will list them that way. The two
 * differ where a thread lists under its launcher, and where a group has threads in Working.
 * Null when the drop moves nothing.
 */
export function storedDropTarget(input: {
  readonly target: DropTarget;
  readonly activeKey: string;
  /** The section that lists the dragged row. */
  readonly listed: SidebarSection | undefined;
  readonly launchTree: ReturnType<typeof sidebarLaunchTree>;
  readonly splitGroups: ReadonlyMap<string, readonly string[]>;
  /** Every thread that holds a place, also those in Working. */
  readonly threads: ReadonlyMap<string, LaunchRow>;
  readonly keysById: ReadonlyMap<string, string | null | undefined>;
}): DropTarget | null {
  const { activeKey, launchTree, threads } = input;
  let target = input.target;
  if (!target.bounds || target.section === "settled") return target;
  const stored = launchTree.stored[target.section === "pinned" ? 0 : 1]!;
  const splitGroups = target.section === "active" ? input.splitGroups : new Map<string, never>();
  const placement = launchDropBounds(
    launchTree,
    stored,
    activeKey,
    target.bounds,
    target,
    input.keysById,
  );
  if (!placement) return null;
  const groupOf = (key: string) => threads.get(key)?.group?.id;
  target = {
    ...target,
    ...placement,
    bounds: splitGroupBounds(placement.bounds, target.group, splitGroups, groupOf),
  };
  const from = groupOf(activeKey);
  const rowsOf = (group: string) => stored.filter((row) => row.group?.id === group);
  const keyOf = (row: LaunchRow) => scopedThreadKey(scopeThreadRef(row.environmentId, row.id));
  if (from !== undefined && input.listed === target.section) {
    target = dropFromGroup(
      target,
      activeKey,
      from,
      splitGroups.get(from) ?? rowsOf(from).map(keyOf),
    );
  }
  // Where rows and stored order differ, a drop that keeps the rows can still need a key.
  const exact =
    target.exact === true ||
    [from, target.group].some((group) => group != null && splitGroups.has(group)) ||
    (from !== undefined && rowsOf(from).some((row) => launchTree.parent.has(keyOf(row))));
  return { ...target, exact };
}
