{{/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
*/}}
{{- define "remediation-orchestrator-relay-agent.name" -}}
{{- $name := .Chart.Name -}}
{{- if and .Chart.IsRoot (eq $name "maestro-relay-agent") -}}
{{- $name = "remediation-orchestrator-relay-agent" -}}
{{- end -}}
{{- default $name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.validateNicoGRPC" -}}
{{- if .Values.nicoGRPC.vaultPKI.enabled -}}
{{- $_ := required "nicoGRPC.rootCAConfigMap.name is required when nicoGRPC.vaultPKI.enabled is true" .Values.nicoGRPC.rootCAConfigMap.name -}}
{{- end -}}
{{- if and .Values.nicoGRPC.rootCAConfigMap.create (not .Values.nicoGRPC.rootCAConfigMap.name) -}}
{{- fail "nicoGRPC.rootCAConfigMap.name is required when rootCAConfigMap.create is true" -}}
{{- end -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := include "remediation-orchestrator-relay-agent.name" . -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.labels" -}}
app.kubernetes.io/name: {{ include "remediation-orchestrator-relay-agent.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimAll "-._" | quote }}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.clientCAConfigMapName" -}}
{{- if .Values.tls.clientCAConfigMap.create -}}
{{- required "tls.clientCAConfigMap.name is required when tls.clientCAConfigMap.create is true" .Values.tls.clientCAConfigMap.name -}}
{{- else -}}
{{- required "tls.clientCAConfigMap.name is required when the relay agent is enabled" .Values.tls.clientCAConfigMap.name -}}
{{- end -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.approvalPolicyName" -}}
{{- default (printf "%s.%s.%s-policy" .root.Release.Namespace .root.Release.Name .mode) .certificate.approvalPolicyName -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.image" -}}
{{- $repository := required "image.repository is required" .Values.image.repository -}}
{{- if eq (empty .Values.image.tag) (empty .Values.image.digest) -}}
{{- fail "set exactly one of image.tag or image.digest" -}}
{{- end -}}
{{- if .Values.image.digest -}}
{{- if not (regexMatch `^sha256:[a-f0-9]{64}$` .Values.image.digest) -}}
{{- fail "image.digest must be sha256:<64 lowercase hex characters>" -}}
{{- end -}}
{{- printf "%s@%s" $repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%v" $repository .Values.image.tag -}}
{{- end -}}
{{- end -}}

{{- define "remediation-orchestrator-relay-agent.validateCertificateModes" -}}
{{- if or .Values.certificates.server.enabled .Values.certificates.client.enabled -}}
{{- $_ := required "certificates.vault.server is required when certificate issuance is enabled" .Values.certificates.vault.server -}}
{{- $_ := required "certificates.vault.path is required when certificate issuance is enabled" .Values.certificates.vault.path -}}
{{- $_ := required "certificates.vault.namespace is required when certificate issuance is enabled" .Values.certificates.vault.namespace -}}
{{- end -}}
{{- if and .Values.certificates.server.enabled .Values.certificates.client.enabled -}}
{{- fail "enable either certificates.server or certificates.client in one release, not both" -}}
{{- end -}}
{{- if .Values.certificates.server.enabled -}}
{{- if ne .Release.Namespace .Values.certificates.server.namespace -}}
{{- fail (printf "certificates.server must be installed in namespace %q for its Vault role" .Values.certificates.server.namespace) -}}
{{- end -}}
{{- $_ := required "certificates.server.dnsName is required when certificates.server.enabled is true" .Values.certificates.server.dnsName -}}
{{- $_ := required "certificates.server.auth.mountPath is required when certificates.server.enabled is true" .Values.certificates.server.auth.mountPath -}}
{{- end -}}
{{- if .Values.certificates.client.enabled -}}
{{- if ne .Release.Namespace .Values.certificates.client.namespace -}}
{{- fail (printf "certificates.client must be installed in namespace %q for its Vault role" .Values.certificates.client.namespace) -}}
{{- end -}}
{{- $_ := required "certificates.client.commonName is required when certificates.client.enabled is true" .Values.certificates.client.commonName -}}
{{- $_ := required "certificates.client.auth.mountPath is required when certificates.client.enabled is true" .Values.certificates.client.auth.mountPath -}}
{{- end -}}
{{- if .Values.certificates.callHome.maestroServer.enabled -}}
{{- if not .Values.certificates.client.enabled -}}
{{- fail "certificates.callHome.maestroServer requires certificates.client in the Maestro namespace" -}}
{{- end -}}
{{- $_ := required "certificates.callHome.maestroServer.dnsName is required" .Values.certificates.callHome.maestroServer.dnsName -}}
{{- $_ := required "certificates.callHome.maestroServer.uriSAN is required for the Maestro replica identity" .Values.certificates.callHome.maestroServer.uriSAN -}}
{{- $_ := required "certificates.callHome.maestroServer.vaultPath is required" .Values.certificates.callHome.maestroServer.vaultPath -}}
{{- $_ := required "certificates.callHome.maestroServer.auth.mountPath is required" .Values.certificates.callHome.maestroServer.auth.mountPath -}}
{{- if not (regexMatch `^spiffe://[A-Za-z0-9.-]+/maestro/replica/[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$` .Values.certificates.callHome.maestroServer.uriSAN) -}}
{{- fail "certificates.callHome.maestroServer.uriSAN must be a Maestro replica SPIFFE URI" -}}
{{- end -}}
{{- end -}}
{{- if .Values.certificates.callHome.agentClient.enabled -}}
{{- if not .Values.certificates.server.enabled -}}
{{- fail "certificates.callHome.agentClient requires certificates.server in the Agent namespace" -}}
{{- end -}}
{{- $_ := required "certificates.callHome.agentClient.dnsName is required" .Values.certificates.callHome.agentClient.dnsName -}}
{{- $_ := required "certificates.callHome.agentClient.uriSAN is required for the Agent tenant/site identity" .Values.certificates.callHome.agentClient.uriSAN -}}
{{- $_ := required "certificates.callHome.agentClient.vaultPath is required" .Values.certificates.callHome.agentClient.vaultPath -}}
{{- $_ := required "certificates.callHome.agentClient.auth.mountPath is required" .Values.certificates.callHome.agentClient.auth.mountPath -}}
{{- if not (regexMatch `^spiffe://[A-Za-z0-9.-]+/maestro/agent/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}/[A-Za-z0-9](?:[A-Za-z0-9._-]{0,253}[A-Za-z0-9])?$` .Values.certificates.callHome.agentClient.uriSAN) -}}
{{- fail "certificates.callHome.agentClient.uriSAN must be a Maestro Agent SPIFFE URI with a canonical tenant UUID" -}}
{{- end -}}
{{- $identity := splitList "/" .Values.certificates.callHome.agentClient.uriSAN -}}
{{- if eq (index $identity 5) "00000000-0000-0000-0000-000000000000" -}}
{{- fail "certificates.callHome.agentClient.uriSAN tenant UUID must be non-zero" -}}
{{- end -}}
{{- if and .Values.callHome.enabled (ne (last $identity) .Values.callHome.siteID) -}}
{{- fail "callHome.siteID must match the site in certificates.callHome.agentClient.uriSAN" -}}
{{- end -}}
{{- end -}}
{{- $dnsLabel := `[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?` -}}
{{- range $cert := list .Values.certificates.callHome.maestroServer .Values.certificates.callHome.agentClient -}}
{{- if $cert.enabled -}}
{{- $trustDomain := index (splitList "/" $cert.uriSAN) 2 -}}
{{- if or (gt (len $trustDomain) 253) (not (regexMatch (printf `^%s(\.%s)*$` $dnsLabel $dnsLabel) $trustDomain)) -}}
{{- fail "call-home URI trust domain must be a lowercase DNS name with labels of at most 63 characters and total length at most 253" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
