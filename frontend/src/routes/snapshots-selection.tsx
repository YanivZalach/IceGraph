import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { snapshotSelectionSearchSchema } from "../shared/lib/searchParams";

export const Route = createFileRoute("/snapshots-selection")({
  validateSearch: snapshotSelectionSearchSchema,
  component: lazyRouteComponent(() => import("../pages/SnapshotSelectionPage")),
});
