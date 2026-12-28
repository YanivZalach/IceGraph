import { useTableGraphData } from "../features/table/tableGraphData";
import { buildGraphData } from "../utils/tableGraphData";
import PanelIssueNotice from "../components/PanelIssueNotice";
import FileTreeView from "../features/fileTree/FileTreeView";
import { fileTreeContextSchema } from "../features/fileTree/schemas";

const FileTreePage = () => {
  const graphData = useTableGraphData();
  const rawGraphData: unknown = buildGraphData(graphData);
  const graphDataResult = fileTreeContextSchema.safeParse(rawGraphData);
  if (!graphDataResult.success) {
    const validationErrors = graphDataResult.error.issues.map(
      ({ message, path }) => `${path.join(".") || "data"}: ${message}`,
    );
    return (
      <div className="h-graph bg-canvas p-6">
        <PanelIssueNotice type="error">
          {["File tree data is invalid.", ...validationErrors]}
        </PanelIssueNotice>
      </div>
    );
  }

  return <FileTreeView graphData={graphDataResult.data} />;
};

export default FileTreePage;
