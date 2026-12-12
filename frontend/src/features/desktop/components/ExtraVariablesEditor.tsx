import { UI_HELPER_TEXT_CLASS } from "../../../uiTypography";
import { CONTROL_CLASS, LABEL_CLASS } from "../controlClass";
import { createExtraVariableId, type ExtraVariable } from "../desktopForm";

interface ExtraVariablesEditorProps {
  variables: ExtraVariable[];
  onChange: (variables: ExtraVariable[]) => void;
}

const ExtraVariablesEditor = ({
  variables,
  onChange,
}: ExtraVariablesEditorProps) => {
  const handleEdit = (id: string, changes: Partial<ExtraVariable>) => {
    onChange(
      variables.map((variable) =>
        variable.id === id ? { ...variable, ...changes } : variable,
      ),
    );
  };

  return (
    <div className="flex flex-col gap-2">
      <span className={LABEL_CLASS}>Extra variables</span>
      <p className={UI_HELPER_TEXT_CLASS}>
        Environment variables for IceGraph and the libraries it uses, such as
        catalog properties, <code>HADOOP_CONF_DIR</code>, <code>JAVA_HOME</code>{" "}
        or <code>KRB5CCNAME</code> for HDFS, or IceGraph settings like{" "}
        <code>MAX_DATA_FILES_TO_COLLECT</code>.
      </p>
      {variables.map((variable) => (
        <div key={variable.id} className="flex gap-2">
          <input
            aria-label="Variable name"
            title={variable.key}
            value={variable.key}
            placeholder="NAME"
            spellCheck={false}
            className={`${CONTROL_CLASS} min-w-0 flex-[3] font-mono`}
            onChange={(event) => {
              handleEdit(variable.id, { key: event.target.value });
            }}
          />
          <input
            aria-label={`Value of ${variable.key || "new variable"}`}
            value={variable.value}
            placeholder="value"
            spellCheck={false}
            className={`${CONTROL_CLASS} min-w-0 flex-[2] font-mono`}
            onChange={(event) => {
              handleEdit(variable.id, { value: event.target.value });
            }}
          />
          <button
            type="button"
            title="Remove this variable"
            aria-label={`Remove ${variable.key || "new variable"}`}
            className="shrink-0 rounded-lg border border-edge px-3 text-sm text-slate-400 transition hover:border-rose-500 hover:text-rose-400"
            onClick={() => {
              onChange(variables.filter(({ id }) => id !== variable.id));
            }}
          >
            Remove
          </button>
        </div>
      ))}
      <button
        type="button"
        className="self-start rounded-lg border border-edge px-3 py-1.5 text-sm text-slate-300 transition hover:border-accent hover:text-white"
        onClick={() => {
          onChange([
            ...variables,
            { id: createExtraVariableId(), key: "", value: "" },
          ]);
        }}
      >
        Add variable
      </button>
    </div>
  );
};
export default ExtraVariablesEditor;
