import { useRouterState } from "@tanstack/react-router";

interface SpecsMetadataSource {
  isTablePage: boolean;
  shouldUseCurrentMetadata: boolean;
}

export const useSpecsMetadataSource = (): SpecsMetadataSource => {
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  // The pathname changes before the page does, so ask which page is still shown.
  const isTablePage = useRouterState({
    select: (state) =>
      state.matches.some(({ routeId }) => routeId === "/table"),
  });
  return {
    isTablePage,
    shouldUseCurrentMetadata:
      pathname === "/snapshots-selection" || pathname.startsWith("/partition/"),
  };
};
