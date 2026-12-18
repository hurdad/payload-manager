{{- define "pm.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "pm.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else if contains (include "pm.name" .) .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "pm.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "pm.selector" -}}
app.kubernetes.io/name: {{ include "pm.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "pm.labels" -}}
{{ include "pm.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{- /* The runtime config as text, whether the values give a map or a text. */ -}}
{{- define "pm.config" -}}
{{- if kindIs "string" .Values.config }}
{{- required "config must hold the server's runtime config" .Values.config }}
{{- else }}
{{- toYaml (required "config must hold the server's runtime config" .Values.config) }}
{{- end }}
{{- end }}

{{- /* http or https: what the gateway serves, for its probes and the notes. */ -}}
{{- define "pm.gatewayScheme" -}}
{{- $scheme := .Values.gateway.scheme | default "http" | lower }}
{{- if not (has $scheme (list "http" "https")) }}
{{- fail (printf "gateway.scheme must be http or https, not %q" .Values.gateway.scheme) }}
{{- end }}
{{- $scheme }}
{{- end }}

{{- /*
The container port, the gateway's GRPC_ADDR and the Service all follow containerPort, while the server
listens where config.server.bind_address says. When the config is a map the two can be compared, and a
difference is an install that never becomes ready: say so now. A config given as one text is not parsed.
*/ -}}
{{- define "pm.checkPort" -}}
{{- if kindIs "map" .Values.config }}
{{- $bind := dig "server" "bind_address" "" .Values.config | toString }}
{{- if $bind }}
{{- $port := regexFind "[0-9]+$" $bind }}
{{- if ne $port (.Values.containerPort | int | toString) }}
{{- fail (printf "containerPort is %v but config.server.bind_address is %q: the server would listen on a port the probes, the Service and the gateway do not use. Set containerPort to the port of bind_address." .Values.containerPort $bind) }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
