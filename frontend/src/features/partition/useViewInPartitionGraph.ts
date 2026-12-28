import type { MouseEvent } from "react";
import { useNavigate } from "@tanstack/react-router";
import { useViewInGraph } from "../../hooks/useViewInGraph";

interface ViewInPartitionGraph {
  viewInGraph: (event: MouseEvent<HTMLButtonElement>, fileId: string) => void;
}

export const useViewInPartitionGraph = (): ViewInPartitionGraph => {
  const navigate = useNavigate({ from: "/partition/filetree" });
  const { viewInGraph: openInNewTab } = useViewInGraph("/partition/graph");

  return {
    viewInGraph: (event, fileId) => {
      if (event.ctrlKey || event.metaKey) {
        openInNewTab(event, fileId);
        return;
      }
      event.stopPropagation();
      // Same tab, so the graph reuses the collected files instead of submitting the request again.
      void navigate({
        to: "/partition/graph",
        search: (previous) => ({
          ...previous,
          filetree_group_by: undefined,
          filetree_grouping: undefined,
          filetree_search: undefined,
          timeline_branch: undefined,
          timeline_event: undefined,
          timeline_kind: undefined,
          select_node_id: fileId,
          lineage_node_id: fileId,
        }),
      });
    },
  };
};
