import { useSearch } from "@tanstack/react-router";
import PanelIssueNotice from "../components/PanelIssueNotice";
import GraphView from "../features/graph/GraphView";
import { graphViewDataSchema } from "../features/graph/graphViewSchemas";
import { buildFileGraph } from "../features/graph/model/graphModel";
import { useTableGraphData } from "../features/table/tableGraphData";
import { buildGraphData } from "../utils/tableGraphData";

const GraphPage = () => {
  const tableName = useSearch({ from: "/table/graph" }).table ?? "";
  const graphData = useTableGraphData();
  const rawGraphData: unknown = buildGraphData(graphData);
  const graphDataResult = graphViewDataSchema.safeParse(rawGraphData);
  if (!graphDataResult.success) {
    const validationErrors = graphDataResult.error.issues.map(
      ({ message, path }) => `${path.join(".") || "data"}: ${message}`,
    );
    return (
      <div className="h-graph bg-canvas p-6">
        <PanelIssueNotice type="error">
          {["Graph data is invalid.", ...validationErrors]}
        </PanelIssueNotice>
      </div>
    );
  }

  return (
    <GraphView
      fileGraph={buildFileGraph(graphDataResult.data)}
      tableName={tableName}
    />
  );
};

export default GraphPage;
