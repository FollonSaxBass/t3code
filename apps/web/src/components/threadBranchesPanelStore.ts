import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { create } from "zustand";

/** The thread whose launch tree the branches panel shows. Each request is a new object. */
export const useThreadBranchesPanel = create<{
  readonly request: { readonly thread: ScopedThreadRef } | null;
}>(() => ({ request: null }));

export const openThreadBranches = (thread: ScopedThreadRef) =>
  useThreadBranchesPanel.setState({ request: { thread } });

export const closeThreadBranches = () => useThreadBranchesPanel.setState({ request: null });
