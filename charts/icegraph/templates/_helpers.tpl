{{- define "icegraph.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "icegraph.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "icegraph.selectorLabels" -}}
app.kubernetes.io/name: {{ include "icegraph.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "icegraph.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "icegraph.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "icegraph.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "icegraph.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Whole numbers arrive as floats, which would render large ones as 1e+06. */}}
{{- define "icegraph.envValue" -}}
{{- if and (kindIs "float64" .) (eq (floor .) .) }}
{{- int64 . }}
{{- else }}
{{- . }}
{{- end }}
{{- end }}

{{- define "icegraph.port" -}}
{{- include "icegraph.envValue" (default 5050 (get (.Values.env | default dict) "APPLICATION_PORT")) }}
{{- end }}

{{/* A Secret the chart doesn't create can't be inspected, so IceGraph itself checks that one at startup. */}}
{{- define "icegraph.validateEnv" -}}
{{- $env := .Values.env | default dict }}
{{- $secretEnv := .Values.secretEnv | default dict }}
{{- $configured := list }}
{{- range $name := list "SPARK_REMOTE" "DUCKDB_REMOTE" "PYICEBERG_CATALOG_NAME" }}
{{- /* The same precedence as in the container: extraEnv, then env, then secretEnv. */}}
{{- $value := index $secretEnv $name }}
{{- if not (kindIs "invalid" (index $env $name)) }}
{{- $value = index $env $name }}
{{- end }}
{{- $isSet := and (not (kindIs "invalid" $value)) (trim (toString $value)) }}
{{- range $.Values.extraEnv }}
{{- if eq .name $name }}
{{- $isSet = or .valueFrom (and (not (kindIs "invalid" .value)) (trim (toString .value))) }}
{{- end }}
{{- end }}
{{- if $isSet }}
{{- $configured = append $configured $name }}
{{- end }}
{{- end }}
{{- if gt (len $configured) 1 }}
{{- fail (printf "%s are set. Set only one of SPARK_REMOTE, DUCKDB_REMOTE and PYICEBERG_CATALOG_NAME." (join " and " $configured)) }}
{{- end }}
{{- if and (not $configured) (not .Values.existingSecret) }}
{{- fail "No backend is configured. Set one of env.SPARK_REMOTE, env.DUCKDB_REMOTE and env.PYICEBERG_CATALOG_NAME." }}
{{- end }}
{{- $hasMisplacedPort := hasKey $secretEnv "APPLICATION_PORT" }}
{{- range .Values.extraEnv }}
{{- if eq .name "APPLICATION_PORT" }}
{{- $hasMisplacedPort = true }}
{{- end }}
{{- end }}
{{- if $hasMisplacedPort }}
{{- fail "Set APPLICATION_PORT in env, not in secretEnv or extraEnv, so the container port and the probes follow it." }}
{{- end }}
{{- end }}
