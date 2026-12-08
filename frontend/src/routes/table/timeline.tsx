import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { timelineSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/table/timeline")({
  validateSearch: timelineSearchSchema,
  component: lazyRouteComponent(
    () => import("../../features/timeline/components/TimelinePage"),
  ),
});
