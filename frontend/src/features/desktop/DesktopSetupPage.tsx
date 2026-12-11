import { useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import PageLoader from "../../components/PageLoader";
import { clearSavedCatalog } from "../catalog/api/catalogQueries";
import {
  UI_BODY_MUTED_CLASS,
  UI_ERROR_TEXT_CLASS,
  UI_PAGE_TITLE_CLASS,
} from "../../uiTypography";
import {
  desktopSettingsQueryOptions,
  saveDesktopVariables,
} from "./api/desktopQueries";
import DesktopSettingsForm from "./components/DesktopSettingsForm";

const DesktopSetupPage = () => {
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const [restartingFrom, setRestartingFrom] = useState<string | undefined>();
  const settingsQuery = useQuery(desktopSettingsQueryOptions(restartingFrom));
  const settings = settingsQuery.data;
  const saveMutation = useMutation({
    mutationFn: saveDesktopVariables,
    onSuccess: () => {
      setRestartingFrom(settings?.started_at);
    },
  });
  const hasRestarted =
    restartingFrom !== undefined &&
    settings !== undefined &&
    settings !== null &&
    settings.started_at !== restartingFrom;

  // The restarted server may read a different catalog, so the saved table list must go before Home opens.
  useEffect(() => {
    if (!hasRestarted) return;
    void clearSavedCatalog(queryClient).then(() => navigate({ to: "/" }));
  }, [hasRestarted, navigate, queryClient]);

  if (settingsQuery.isPending) return <PageLoader />;

  return (
    <main className="mx-auto flex w-full max-w-3xl flex-col gap-4 px-6 py-8">
      <section className="rounded-2xl border border-edge bg-surface p-6 shadow-xl">
        <h1 className={`${UI_PAGE_TITLE_CLASS} mb-2`}>Backend settings</h1>
        {settings === null || settings === undefined ? (
          <p className={UI_BODY_MUTED_CLASS}>
            Backend settings can only be changed in the IceGraph desktop app.
            This IceGraph server is configured with environment variables.
          </p>
        ) : restartingFrom === undefined ? (
          <>
            <p className={`${UI_BODY_MUTED_CLASS} mb-2`}>
              Choose how IceGraph reads your Iceberg tables. Saving restarts
              IceGraph with the new settings. They are stored as plain text in{" "}
              <code className="break-all text-xs">{settings.config_file}</code>.
            </p>
            {settings.error !== null && settings.variables.length > 0 && (
              <p className={`${UI_ERROR_TEXT_CLASS} mb-4`}>{settings.error}</p>
            )}
            <DesktopSettingsForm
              savedVariables={settings.variables}
              isSaving={saveMutation.isPending}
              saveError={saveMutation.error?.message ?? null}
              onSave={(variables) => {
                saveMutation.mutate(variables);
              }}
            />
          </>
        ) : (
          <p role="status" className={UI_BODY_MUTED_CLASS}>
            Restarting IceGraph with the new settings...
          </p>
        )}
      </section>
    </main>
  );
};
export default DesktopSetupPage;
