import FileTreeView from "../features/fileTree/FileTreeView";
import { buildFileTreeGraphIndex } from "../features/fileTree/model/graphIndex";
import InvalidGraphDataNotice from "../features/table/components/InvalidGraphDataNotice";
import { useTableGraphData } from "../features/table/tableGraphData";
import { readTableGraphNodes } from "../features/table/tableGraphNodes";

const FileTreePage = () => {
  const graphData = useTableGraphData();
  const tableGraph = readTableGraphNodes(graphData.nodes);
  if (!tableGraph.success) {
    return (
      <InvalidGraphDataNotice
        title="File tree data is invalid."
        issues={tableGraph.issues}
      />
    );
  }

  return (
    <FileTreeView
      graphIndex={buildFileTreeGraphIndex(tableGraph.nodes)}
      metadata={graphData.metadata}
    />
  );
};

export default FileTreePage;
