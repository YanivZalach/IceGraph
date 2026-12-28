import PanelIssueNotice from "../../../components/PanelIssueNotice";

interface InvalidGraphDataNoticeProps {
  title: string;
  issues: string[];
}

const InvalidGraphDataNotice = ({
  title,
  issues,
}: InvalidGraphDataNoticeProps) => (
  <div className="h-graph w-full bg-canvas p-6">
    <PanelIssueNotice type="error">{[title, ...issues]}</PanelIssueNotice>
  </div>
);

export default InvalidGraphDataNotice;
