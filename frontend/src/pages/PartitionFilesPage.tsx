import { buildFileTreeGraphIndex } from "../features/fileTree/model/graphIndex";
import PartitionFilesView from "../features/partition/PartitionFilesView";
import { usePartitionData } from "../features/partition/partitionData";
import InvalidGraphDataNotice from "../features/table/components/InvalidGraphDataNotice";
import { readTableGraphNodes } from "../features/table/tableGraphNodes";

const PartitionFilesPage = () => {
  const { partitionFiles } = usePartitionData();
  const tableGraph = readTableGraphNodes(partitionFiles.nodes);
  if (!tableGraph.success) {
    return (
      <InvalidGraphDataNotice
        title="Partition files data is invalid."
        issues={tableGraph.issues}
      />
    );
  }

  return (
    <PartitionFilesView
      graphIndex={buildFileTreeGraphIndex(tableGraph.nodes)}
      summary={partitionFiles.summary}
    />
  );
};

export default PartitionFilesPage;
