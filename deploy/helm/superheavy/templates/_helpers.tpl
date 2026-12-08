{{- define "superheavy.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "superheavy.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "superheavy.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "superheavy.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "superheavy.storeUrl" -}}
s3://{{ required "copy.bucket is required" .Values.copy.bucket }}/{{ .Values.copy.prefix | trimAll "/" }}
{{- end -}}

{{- define "superheavy.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "superheavy.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/*
The servers' superheavy.toml without its bypass key. The pods restart when this changes; the
bypass reaches running servers through the mounted ConfigMap with no restart.
*/}}
{{- define "superheavy.serverConfig" -}}
{{- $server := .Values.server -}}
telemetry = {{ .Values.telemetry }}
listen = "0.0.0.0:8085"
snowflake = {{ required "snowflake.url is required" .Values.snowflake.url | quote }}
audit_log = "/dev/stdout"
metrics = "0.0.0.0:9090"

[clients]
allow = {{ required "server.allow must list the client networks" $server.allow | toJson }}
trusted_proxies = {{ $server.trustedProxies | default list | toJson }}
{{- if $server.tls.secretName }}

[tls]
certificate = "/etc/superheavy/tls/tls.crt"
private_key = "/etc/superheavy/tls/tls.key"
{{- end }}

[copy]
source = {{ required "copy.source is required" .Values.copy.source | quote }}
store = {{ include "superheavy.storeUrl" . | quote }}
work_dir = "/var/lib/superheavy/worker"
tolerance_seconds = {{ .Values.copy.toleranceSeconds | int }}
{{- with .Values.copy.tolerances }}

[copy.tolerances]
{{- range $table, $seconds := . }}
{{ $table | quote }} = {{ $seconds | int }}
{{- end }}
{{- end }}
{{- if $server.ui.enabled }}

[ui]
listen = "0.0.0.0:8086"
peers_dns = "{{ include "superheavy.fullname" . }}-peers.{{ .Release.Namespace }}.svc:8086"
{{- end }}
{{- end }}
