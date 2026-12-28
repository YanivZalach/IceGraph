import { useTableGraphData } from "../../table/tableGraphData";
import { tableMetadataSchema } from "../api/tableMetadataSchema";
import { buildTimeline } from "../lib/buildTimeline";
import type { TimelineData } from "../lib/timelineRow";

export const useTimelineData = (): TimelineData => {
  const graphData = useTableGraphData();
  // Nodes are validated one at a time by buildTimeline; the table metadata
  // degrades to id-only descriptions instead of failing the page.
  const tableMetadata = tableMetadataSchema.safeParse(graphData.metadata);
  return buildTimeline(
    graphData.nodes,
    tableMetadata.success ? tableMetadata.data : null,
  );
};
