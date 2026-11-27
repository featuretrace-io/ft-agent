{{- define "counternoise.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "counternoise.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "counternoise.selectorLabels" -}}
app.kubernetes.io/name: {{ include "counternoise.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "counternoise.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "counternoise.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "counternoise.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "counternoise.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* The kind, checked once so a typo fails the install instead of rendering nothing. */}}
{{- define "counternoise.kind" -}}
{{- if not (has .Values.kind (list "DaemonSet" "Deployment")) -}}
{{- fail (printf "kind must be DaemonSet or Deployment, got %q" .Values.kind) -}}
{{- end -}}
{{- .Values.kind -}}
{{- end -}}

{{/* Pod logs are read only by a DaemonSet: a Deployment sees one node. */}}
{{- define "counternoise.podLogs" -}}
{{- if and (eq (include "counternoise.kind" .) "DaemonSet") .Values.kubernetes.enabled -}}true{{- end -}}
{{- end -}}
