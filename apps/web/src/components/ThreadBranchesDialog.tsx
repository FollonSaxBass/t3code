import { createEnvironmentRpcQueryAtomFamily } from "@t3tools/client-runtime/state/runtime";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts/orchestrationV2";
import { msg, useMessages } from "gt-react";
import { connectionAtomRuntime } from "../connection/runtime";
import { useQuietThreadShells } from "../state/entities";
import { useEnvironmentQuery } from "../state/query";
import { BranchTimeline } from "./BranchTimeline";
import { Dialog, DialogPopup, DialogTitle } from "./ui/dialog";

const branches = createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
  label: "environment-data:thread-branches",
  tag: ORCHESTRATION_V2_WS_METHODS.getThreadBranches,
  staleTimeMs: 0,
  idleTtlMs: 0,
});

export function ThreadBranchesDialog({
  thread,
  close,
  navigate,
}: {
  thread: ScopedThreadRef;
  close: () => void;
  navigate: (ref: ScopedThreadRef) => void;
}) {
  const m = useMessages();
  const shells = useQuietThreadShells(true);
  const { data, error } = useEnvironmentQuery(
    branches({
      environmentId: thread.environmentId,
      input: { threadId: thread.threadId },
    }),
  );
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <DialogPopup className="w-[94vw] max-w-6xl">
        <div className="flex min-h-0 flex-col gap-3 p-5">
          <DialogTitle>{m(msg("Thread branches"))}</DialogTitle>
          {data?.rows.length ? (
            <BranchTimeline
              {...data}
              initial={thread.threadId}
              shells={shells.filter((shell) => shell.environmentId === thread.environmentId)}
              open={(threadId) => {
                close();
                navigate({ ...thread, threadId });
              }}
            />
          ) : (
            <p className="text-sm text-muted-foreground">
              {error ?? (data ? m(msg("This thread has no branches.")) : m(msg("Loading…")))}
            </p>
          )}
        </div>
      </DialogPopup>
    </Dialog>
  );
}
