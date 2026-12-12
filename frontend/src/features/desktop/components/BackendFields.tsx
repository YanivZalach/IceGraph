import { UI_HELPER_TEXT_CLASS } from "../../../uiTypography";
import { CONTROL_CLASS, LABEL_CLASS } from "../controlClass";
import { CATALOG_TYPES, type DesktopForm } from "../desktopForm";
import SettingTextField from "./SettingTextField";

interface BackendFieldsProps {
  form: DesktopForm;
  onChange: (changes: Partial<DesktopForm>) => void;
}

const BackendFields = ({ form, onChange }: BackendFieldsProps) => {
  if (form.backend === "spark") {
    return (
      <SettingTextField
        label="Spark Connect URL"
        value={form.sparkRemote}
        placeholder="sc://spark-connect-host:15002"
        onChange={(sparkRemote) => {
          onChange({ sparkRemote });
        }}
      />
    );
  }

  if (form.backend === "duckdb") {
    return (
      <div className="grid gap-3 sm:grid-cols-2">
        <SettingTextField
          label="Quack URL"
          value={form.duckdbRemote}
          placeholder="quack:duckdb-host:9494"
          onChange={(duckdbRemote) => {
            onChange({ duckdbRemote });
          }}
        />
        <SettingTextField
          label="Token"
          value={form.duckdbToken}
          placeholder="Empty sends no token"
          isSecret
          onChange={(duckdbToken) => {
            onChange({ duckdbToken });
          }}
        />
        <label className="flex items-center gap-2 text-sm text-ink">
          <input
            type="checkbox"
            checked={form.isDuckdbSslDisabled}
            onChange={(event) => {
              onChange({ isDuckdbSslDisabled: event.target.checked });
            }}
          />
          Use plain HTTP instead of TLS
        </label>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="grid gap-3 sm:grid-cols-2">
        <SettingTextField
          label="Catalog name"
          value={form.catalogName}
          placeholder="default"
          onChange={(catalogName) => {
            onChange({ catalogName });
          }}
        />
        <label className="flex flex-col gap-1.5">
          <span className={LABEL_CLASS}>Catalog type</span>
          <select
            value={form.catalogType}
            className={CONTROL_CLASS}
            onChange={(event) => {
              onChange({ catalogType: event.target.value });
            }}
          >
            {CATALOG_TYPES.map((catalogType) => (
              <option key={catalogType} value={catalogType}>
                {catalogType}
              </option>
            ))}
          </select>
        </label>
        <SettingTextField
          label="URI"
          value={form.catalogUri}
          placeholder="https://catalog-host"
          onChange={(catalogUri) => {
            onChange({ catalogUri });
          }}
        />
        <SettingTextField
          label="Warehouse"
          value={form.catalogWarehouse}
          placeholder="s3://bucket/warehouse"
          onChange={(catalogWarehouse) => {
            onChange({ catalogWarehouse });
          }}
        />
      </div>
      <p className={UI_HELPER_TEXT_CLASS}>
        Add any other catalog or storage property below as{" "}
        <code>
          PYICEBERG_CATALOG__{form.catalogName.toUpperCase()}__PROPERTY
        </code>
        , such as <code>S3__ENDPOINT</code> or <code>S3__REGION</code>.
      </p>
    </div>
  );
};
export default BackendFields;
