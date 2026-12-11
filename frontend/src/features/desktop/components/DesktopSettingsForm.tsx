import { useState, type SubmitEvent } from "react";
import { cn } from "../../../shared/lib/cn";
import { UI_ERROR_TEXT_CLASS } from "../../../uiTypography";
import { LABEL_CLASS } from "../controlClass";
import type { DesktopVariable } from "../api/desktopQueries";
import {
  BACKEND_KINDS,
  formFromVariables,
  variablesFromForm,
  type BackendKind,
  type DesktopForm,
} from "../desktopForm";
import BackendFields from "./BackendFields";
import ExtraVariablesEditor from "./ExtraVariablesEditor";

const BACKEND_LABELS: Record<BackendKind, string> = {
  spark: "Spark Connect",
  duckdb: "DuckDB (Quack)",
  pyiceberg: "PyIceberg",
};

interface DesktopSettingsFormProps {
  savedVariables: DesktopVariable[];
  isSaving: boolean;
  saveError: string | null;
  onSave: (variables: DesktopVariable[]) => void;
}

const DesktopSettingsForm = ({
  savedVariables,
  isSaving,
  saveError,
  onSave,
}: DesktopSettingsFormProps) => {
  const [form, setForm] = useState<DesktopForm>(() =>
    formFromVariables(savedVariables),
  );
  const handleChange = (changes: Partial<DesktopForm>): void => {
    setForm((current) => ({ ...current, ...changes }));
  };
  const handleSubmit = (event: SubmitEvent<HTMLFormElement>): void => {
    event.preventDefault();
    onSave(variablesFromForm(form));
  };

  return (
    <form onSubmit={handleSubmit} className="flex flex-col gap-5">
      <fieldset className="flex flex-col gap-1.5">
        <legend className={`${LABEL_CLASS} mb-1.5`}>Backend</legend>
        <div className="flex flex-wrap gap-2">
          {BACKEND_KINDS.map((backend) => (
            <label key={backend} className="cursor-pointer">
              <input
                type="radio"
                name="backend"
                value={backend}
                checked={form.backend === backend}
                className="peer sr-only"
                onChange={() => {
                  handleChange({ backend });
                }}
              />
              <span
                className={cn(
                  "block rounded-lg border px-3 py-1.5 text-sm transition peer-focus-visible:ring-2 peer-focus-visible:ring-accent-text",
                  form.backend === backend
                    ? "border-accent-dark bg-accent-dark text-white"
                    : "border-edge text-slate-300 hover:border-slate-400",
                )}
              >
                {BACKEND_LABELS[backend]}
              </span>
            </label>
          ))}
        </div>
      </fieldset>
      <BackendFields form={form} onChange={handleChange} />
      <ExtraVariablesEditor
        variables={form.extraVariables}
        onChange={(extraVariables) => {
          handleChange({ extraVariables });
        }}
      />
      {saveError !== null && (
        <p role="alert" className={UI_ERROR_TEXT_CLASS}>
          {saveError}
        </p>
      )}
      <button
        type="submit"
        disabled={isSaving}
        className="self-start rounded-lg bg-accent-dark px-4 py-2 text-sm font-semibold text-white transition hover:brightness-110 disabled:cursor-not-allowed disabled:opacity-50"
      >
        {isSaving ? "Saving..." : "Save and restart"}
      </button>
    </form>
  );
};
export default DesktopSettingsForm;
