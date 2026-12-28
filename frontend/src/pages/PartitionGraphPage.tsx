import GraphView from "../features/graph/GraphView";
import { buildFileGraph } from "../features/graph/model/graphModel";
import { usePartitionData } from "../features/partition/partitionData";
import InvalidGraphDataNotice from "../features/table/components/InvalidGraphDataNotice";
import { readTableGraphNodes } from "../features/table/tableGraphNodes";

const PartitionGraphPage = () => {
  const { partitionFiles, metadata } = usePartitionData();
  const tableGraph = readTableGraphNodes(partitionFiles.nodes);
  if (!tableGraph.success) {
    return (
      <InvalidGraphDataNotice
        title="Partition graph data is invalid."
        issues={tableGraph.issues}
      />
    );
  }

  return (
    <GraphView
      fileGraph={buildFileGraph(tableGraph.nodes, metadata)}
      tableName={partitionFiles.summary.table_name}
    />
  );
};

export default PartitionGraphPage;
