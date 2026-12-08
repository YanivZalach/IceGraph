import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { partitionFilesSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/partition/filetree")({
  validateSearch: partitionFilesSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/PartitionFilesPage")),
});
