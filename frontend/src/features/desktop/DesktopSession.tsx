import { useQuery } from "@tanstack/react-query";
import { Navigate, useRouterState } from "@tanstack/react-router";
import { desktopSettingsQueryOptions } from "./api/desktopQueries";
import { useDesktopPageSession } from "./useDesktopPageSession";

const SETUP_PATH = "/setup";

const DesktopSession = () => {
  const { data: settings } = useQuery(desktopSettingsQueryOptions());
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  useDesktopPageSession(settings !== undefined && settings !== null);

  if (settings?.configured === false && pathname !== SETUP_PATH) {
    return <Navigate to="/setup" replace />;
  }
  return null;
};
export default DesktopSession;
