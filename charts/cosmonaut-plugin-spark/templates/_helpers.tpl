{{- define "cosmonaut-plugin-spark.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "cosmonaut-plugin-spark.fullname" -}}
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

{{- define "cosmonaut-plugin-spark.labels" -}}
helm.sh/chart: {{ include "cosmonaut-plugin-spark.name" . }}-{{ .Chart.Version }}
{{ include "cosmonaut-plugin-spark.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "cosmonaut-plugin-spark.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cosmonaut-plugin-spark.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
