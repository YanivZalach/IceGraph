import { useSearch } from "@tanstack/react-router";
import { useTableSpecs } from "../features/specs/tableSpecs";
import { useTableGraphData } from "../features/table/tableGraphData";
import { useMetadataKeyboardScroll } from "../features/metadata/useMetadataKeyboardScroll";
import MetadataOverview from "../features/metadata/components/MetadataOverview";
import MetadataDetails from "../features/metadata/components/MetadataDetails";

const MetadataPage = () => {
  const search = useSearch({ from: "/table/metadata" });
  const { openSpec, detailsOpen, issuesOpen } = useTableSpecs();
  const { metadata } = useTableGraphData();
  useMetadataKeyboardScroll(detailsOpen || issuesOpen);
  return (
    <div className="min-w-0 flex-1 bg-canvas">
      <main className="mx-auto flex max-w-5xl flex-col gap-7 px-5 py-8 md:px-8">
        <MetadataOverview
          metadata={metadata}
          tableName={search.table}
          versionTitle="Latest metadata in the selected range"
        />
        <MetadataDetails metadata={metadata} onOpenSpec={openSpec} />
      </main>
    </div>
  );
};
export default MetadataPage;
