import { useSearch } from "@tanstack/react-router";
import GraphView from "../features/graph/GraphView";
import { buildFileGraph } from "../features/graph/model/graphModel";
import InvalidGraphDataNotice from "../features/table/components/InvalidGraphDataNotice";
import { useTableGraphData } from "../features/table/tableGraphData";
import { readTableGraphNodes } from "../features/table/tableGraphNodes";

const GraphPage = () => {
  const tableName = useSearch({ from: "/table/graph" }).table ?? "";
  const graphData = useTableGraphData();
  const tableGraph = readTableGraphNodes(graphData.nodes);
  if (!tableGraph.success) {
    return (
      <InvalidGraphDataNotice
        title="Graph data is invalid."
        issues={tableGraph.issues}
      />
    );
  }

  return (
    <GraphView
      fileGraph={buildFileGraph(tableGraph.nodes, graphData.metadata)}
      tableName={tableName}
    />
  );
};

export default GraphPage;
