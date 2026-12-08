import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";

export const Route = createFileRoute("/table/metadata")({
  component: lazyRouteComponent(() => import("../../pages/MetadataPage")),
});
