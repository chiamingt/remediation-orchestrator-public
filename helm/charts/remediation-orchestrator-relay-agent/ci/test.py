# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Render the relay chart's workload, optional integrations and identity guards offline."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "tests"))
from nrotest.helpers import check, command, has, run, run_suite, temp_dir, test_env

CHART = Path(__file__).resolve().parents[1]


def helm(values=None, *, namespace="relay", release="relay", error=None, defaults=False):
    env = test_env()
    args = ["helm", "template", release, CHART, "--namespace", namespace]
    if not defaults:
        args += ["-f", CHART / "ci/lint-values.yaml"]
    if values:
        path = Path(temp_dir()) / "values.json"
        path.write_text(json.dumps(values))
        args += ["-f", path]
    result = command(args, env=env)
    if error:
        check.ne(result.returncode, 0, result.stdout)
        has(result.stderr, error)
        return []
    check.eq(result.returncode, 0, result.stderr)
    encoded = run(["yq", "-o", "json", "-I0", "."], env, stdin=result.stdout).stdout
    return [doc for line in encoded.split("\n") if line and (doc := json.loads(line)) is not None]


def one(docs, kind):
    matches = [doc for doc in docs if doc["kind"] == kind]
    check.eq(len(matches), 1, (kind, docs))
    return matches[0]


def container(docs):
    return one(docs, "Deployment")["spec"]["template"]["spec"]["containers"][0]


def certificate_values(mode, namespace):
    return {
        "certificates": {
            "vault": {"server": "https://vault.example.com", "path": "pki/sign/relay", "namespace": "example-vault"},
            mode: {
                "enabled": True,
                "namespace": namespace,
                "dnsName": "relay.example.com",
                "commonName": "relay-client",
                "auth": {"mountPath": "/v1/auth/jwt/cluster", "role": "custom-role", "serviceAccountName": "custom-sa"},
            },
        }
    }


def test_disabled_default_and_lint():
    check.eq(helm(defaults=True), [])
    for args in ([], ["-f", CHART / "ci/lint-values.yaml"]):
        run(["helm", "lint", "--strict", CHART, *args], test_env())


def test_agent_image_and_existing_flag_environment_contract():
    docs = helm()
    pod = one(docs, "Deployment")["spec"]["template"]["spec"]
    app = container(docs)
    check.eq(app["image"], "agent:latest")
    check.false("command" in app, "the chart must use the Agent image's /bin/agent entrypoint")
    check.eq(
        app["env"], [{"name": "SSA_CLIENT_ID", "valueFrom": {"secretKeyRef": {"name": "nico-ssa", "key": "client_id"}}}]
    )
    check.true("--ssa-client-id=$(SSA_CLIENT_ID)" in app["args"])
    check.true("--nico-grpc-root-ca-path=/var/run/secrets/nico-grpc/ca.crt" in app["args"])
    check.false(any(arg.startswith("--maestro-") for arg in app["args"]))
    check.eq(pod["automountServiceAccountToken"], False)
    check.eq(pod["securityContext"]["runAsUser"], 65532)
    check.eq(app["securityContext"]["readOnlyRootFilesystem"], True)
    check.eq(app["readinessProbe"], {"httpGet": {"path": "/status/readyz", "port": "metrics"}})
    check.eq(app["livenessProbe"], {"httpGet": {"path": "/status/livez", "port": "metrics"}})
    check.eq(sorted(doc["kind"] for doc in docs), ["Deployment", "Service", "ServiceMonitor"])
    service = one(docs, "Service")
    check.eq(service["spec"]["selector"], one(docs, "Deployment")["spec"]["selector"]["matchLabels"])
    check.eq([p["port"] for p in service["spec"]["ports"]], [8443, 9443, 9090])


def test_optional_worker_scheduling():
    pod = one(helm(), "Deployment")["spec"]["template"]["spec"]
    check.false("nodeSelector" in pod)
    check.false("tolerations" in pod)

    scheduling = {
        "nodeSelector": {"example.com/role": "relay"},
        "tolerations": [{"key": "example.com/role", "operator": "Equal", "value": "relay", "effect": "NoSchedule"}],
    }
    pod = one(helm(scheduling), "Deployment")["spec"]["template"]["spec"]
    check.eq(pod["nodeSelector"], scheduling["nodeSelector"])
    check.eq(pod["tolerations"], scheduling["tolerations"])


def test_explicit_image_tag_or_digest():
    check.eq(container(helm({"image": {"tag": 123}}))["image"], "agent:123")
    digest = "sha256:" + "a" * 64
    check.eq(container(helm({"image": {"tag": "", "digest": digest}}))["image"], "agent@" + digest)
    for image in ({"tag": ""}, {"digest": digest}):
        helm({"image": image}, error="set exactly one of image.tag or image.digest")
    helm({"image": {"tag": "", "digest": "not-a-digest"}}, error="image.digest must be sha256")
    helm({"image": {"repository": ""}}, error="image.repository is required")


def test_missing_workload_inputs_fail_rendering():
    for path in (
        "nicoRESTBaseURL",
        "ssa.tokenURL",
        "ssa.secretName",
        "tls.serverSecretName",
        "nicoGRPC.address",
        "nicoGRPC.tlsServerName",
        "nicoGRPC.clientTLSSecretName",
    ):
        value = ""
        for key in reversed(path.split(".")):
            value = {key: value}
        helm(value, error=path + " is required")


def test_client_certificate_namespace_and_custom_identity():
    values = certificate_values("client", "custom-server")
    docs = helm(values, namespace="custom-server", defaults=True)
    issuer = one(docs, "Issuer")
    check.eq(issuer["spec"]["vault"]["namespace"], "example-vault")
    auth = issuer["spec"]["vault"]["auth"]["kubernetes"]
    check.eq(auth["role"], "custom-role")
    check.eq(auth["serviceAccountRef"]["name"], "custom-sa")
    check.eq(one(docs, "ServiceAccount")["metadata"]["name"], "custom-sa")
    check.eq(one(docs, "Role")["rules"][0]["resourceNames"], ["custom-sa"])
    check.eq(one(docs, "CertificateRequestPolicy")["spec"]["selector"]["namespace"]["matchNames"], ["custom-server"])
    check.eq(one(docs, "Certificate")["spec"]["usages"][-1], "client auth")
    helm(values, namespace="wrong", defaults=True, error="must be installed in namespace")
    values["certificates"]["server"] = {"enabled": True}
    helm(values, defaults=True, error="enable either certificates.server or certificates.client")


def test_server_certificate_guard_and_explicit_vault_inputs():
    values = certificate_values("server", "custom-agent")
    docs = helm(values, namespace="custom-agent", defaults=True)
    check.eq(one(docs, "Certificate")["spec"]["dnsNames"], ["relay.example.com"])
    helm(values, defaults=True, error="must be installed in namespace")
    for key in ("server", "path", "namespace"):
        saved = values["certificates"]["vault"][key]
        values["certificates"]["vault"][key] = ""
        helm(values, namespace="custom-agent", defaults=True, error="certificates.vault." + key + " is required")
        values["certificates"]["vault"][key] = saved


def test_call_home_flags_and_certificate_identities():
    call_home = {
        "enabled": True,
        "address": "server.example.com:9444",
        "authority": "server.example.com",
        "siteID": "site-a",
    }
    docs = helm({"callHome": call_home})
    app = container(docs)
    for flag in (
        "--maestro-address=server.example.com:9444",
        "--maestro-authority=server.example.com",
        "--site-id=site-a",
        "--agent-instance-id=$(POD_NAME)",
        "--maestro-client-cert-path=/var/run/secrets/maestro-call-home/tls.crt",
        "--maestro-client-key-path=/var/run/secrets/maestro-call-home/tls.key",
        "--maestro-root-ca-path=/var/run/secrets/maestro-call-home/ca.crt",
    ):
        check.true(flag in app["args"], flag)
    check.eq(app["env"][0]["name"], "POD_NAME")
    helm({"callHome": {"enabled": True}}, error="callHome.address is required")
    for mode, peer, identity in (
        ("server", "agentClient", "agent/11111111-1111-4111-8111-111111111111/site-a"),
        ("client", "maestroServer", "replica/server-0"),
    ):
        values = certificate_values(mode, "identities")
        cert = {
            "enabled": True,
            "dnsName": "peer.example.com",
            "uriSAN": "spiffe://example.com/maestro/" + identity,
            "vaultPath": "pki/sign/call-home",
            "auth": {"mountPath": "/v1/auth/jwt/cluster"},
        }
        values["certificates"]["callHome"] = {peer: cert}
        docs = helm(values, namespace="identities", defaults=True)
        check.eq(
            [d["spec"]["uris"] for d in docs if d["kind"] == "Certificate" and "uris" in d["spec"]], [[cert["uriSAN"]]]
        )
        cert["uriSAN"] = "spiffe://example.com/other/identity"
        helm(values, namespace="identities", defaults=True, error="SPIFFE URI")


def call_home_certificate_values(mode="server", namespace="relay"):
    values = certificate_values(mode, namespace)
    peer = "agentClient" if mode == "server" else "maestroServer"
    identity = "agent/11111111-1111-4111-8111-111111111111/site-a" if mode == "server" else "replica/server-0"
    values["certificates"]["callHome"] = {
        peer: {
            "enabled": True,
            "dnsName": "peer.example.com",
            "uriSAN": "spiffe://example.com/maestro/" + identity,
            "vaultPath": "pki/sign/call-home",
            "auth": {"mountPath": "/v1/auth/jwt/cluster"},
        }
    }
    return values


def test_policy_scope_names_and_configurable_certificate_names():
    cluster_kinds = {"CertificateRequestPolicy", "ClusterRole", "ClusterRoleBinding"}
    for mode, peer in (("server", "agentClient"), ("client", "maestroServer")):
        values = call_home_certificate_values(mode)
        docs = helm(values, defaults=True)
        for certificate in (doc for doc in docs if doc["kind"] == "Certificate"):
            check.eq(certificate["spec"]["issuerRef"].get("group"), "cert-manager.io")
        other_release = helm(values, release="other", defaults=True)
        other_values = call_home_certificate_values(mode, "other")
        other_namespace = helm(other_values, namespace="other", defaults=True)
        names = lambda rendered: {(d["kind"], d["metadata"]["name"]) for d in rendered if d["kind"] in cluster_kinds}
        check.false(names(docs) & names(other_release))
        check.false(names(docs) & names(other_namespace))
        for policy in (d for d in docs if d["kind"] == "CertificateRequestPolicy"):
            selector = policy["spec"]["selector"]
            check.eq(selector["namespace"]["matchNames"], ["relay"])
            issuer = selector["issuerRef"]
            check.eq(issuer["kind"], "Issuer")
            check.eq(issuer["group"], "cert-manager.io")
            name = policy["metadata"]["name"]
            role = next(d for d in docs if d["kind"] == "ClusterRole" and d["rules"][0]["resourceNames"] == [name])
            check.true(
                any(
                    d["kind"] == "ClusterRoleBinding" and d["roleRef"]["name"] == role["metadata"]["name"] for d in docs
                )
            )
        expected_issuers = {}
        for cert, number in ((values["certificates"][mode], 120), (values["certificates"]["callHome"][peer], 130)):
            cert.update(secretName=str(number), issuerName=str(number + 1), approvalPolicyName=str(number + 2))
            cert["auth"]["serviceAccountName"] = str(number + 3)
            expected_issuers[cert["approvalPolicyName"]] = cert["issuerName"]
        docs = helm(values, defaults=True)
        check.eq(sorted(d["metadata"]["name"] for d in docs if d["kind"] == "CertificateRequestPolicy"), ["122", "132"])
        for doc in docs:
            check.true(isinstance(doc["metadata"]["name"], str), doc)
            if doc["kind"] == "CertificateRequestPolicy":
                check.eq(doc["spec"]["selector"]["issuerRef"]["name"], expected_issuers[doc["metadata"]["name"]])
            if doc["kind"] == "Certificate":
                check.true(isinstance(doc["spec"]["secretName"], str), doc)
                check.true(isinstance(doc["spec"]["issuerRef"]["name"], str), doc)
            if doc["kind"] == "Issuer":
                check.true(
                    isinstance(doc["spec"]["vault"]["auth"]["kubernetes"]["serviceAccountRef"]["name"], str), doc
                )
            if "roleRef" in doc:
                check.true(isinstance(doc["roleRef"]["name"], str), doc)


def test_call_home_issued_secret_and_site_id_validation():
    values = call_home_certificate_values()
    values["callHome"] = {
        "enabled": True,
        "address": "server.example.com:9444",
        "authority": "server.example.com",
        "siteID": "site-a",
    }
    cert = values["certificates"]["callHome"]["agentClient"]
    cert["secretName"] = "123"
    docs = helm(values)
    deployment = one(docs, "Deployment")
    volume = next(
        v for v in deployment["spec"]["template"]["spec"]["volumes"] if v["name"] == "maestro-call-home-client-tls"
    )
    check.eq(volume["secret"]["secretName"], "123")
    check.true("123" in deployment["metadata"]["annotations"]["secret.reloader.stakater.com/reload"].split(","))
    for site_id in ("a", "site-a", "a" * 255):
        values["callHome"]["siteID"] = site_id
        cert["uriSAN"] = "spiffe://example.com/maestro/agent/11111111-1111-4111-8111-111111111111/" + site_id
        helm(values)
    for site_id in ("-west", "west-", "a" * 256):
        values["callHome"]["siteID"] = site_id
        cert["uriSAN"] = "spiffe://example.com/maestro/agent/11111111-1111-4111-8111-111111111111/" + site_id
        helm(values, error="SPIFFE URI")
    cert["enabled"] = False
    values["callHome"]["siteID"] = "site-a"
    values["callHome"]["clientTLSSecretName"] = "external-client"
    docs = helm(values)
    deployment = one(docs, "Deployment")
    volume = next(
        v for v in deployment["spec"]["template"]["spec"]["volumes"] if v["name"] == "maestro-call-home-client-tls"
    )
    check.eq(volume["secret"]["secretName"], "external-client")


def test_call_home_agent_identity_validation():
    values = call_home_certificate_values()
    values["callHome"] = {
        "enabled": True,
        "address": "server.example.com:9444",
        "authority": "server.example.com",
        "siteID": "site-a",
    }
    cert = values["certificates"]["callHome"]["agentClient"]
    helm(values)
    values["callHome"]["siteID"] = "site-b"
    helm(values, error="callHome.siteID must match")
    values["callHome"]["enabled"] = False
    helm(values)
    values["callHome"]["enabled"] = True
    cert["enabled"] = False
    helm(values)
    cert["enabled"] = True
    values["callHome"]["siteID"] = "site-a"
    for tenant in ("00000000-0000-0000-0000-000000000000", "1" * 36, "-" * 36):
        cert["uriSAN"] = "spiffe://example.com/maestro/agent/" + tenant + "/site-a"
        helm(values, error="tenant UUID")


def test_call_home_trust_domain_validation():
    longest = ".".join(["a" * 63] * 3 + ["a" * 61])
    for mode, peer, identity in (
        ("server", "agentClient", "agent/11111111-1111-4111-8111-111111111111/site-a"),
        ("client", "maestroServer", "replica/server-0"),
    ):
        values = call_home_certificate_values(mode)
        cert = values["certificates"]["callHome"][peer]
        cert["secretName"] = "call-home-identity"
        for domain in ("example.com", "x", longest):
            cert["uriSAN"] = "spiffe://" + domain + "/maestro/" + identity
            docs = helm(values, defaults=True)
            call_home = one([doc for doc in docs if doc["metadata"]["name"] == cert["secretName"]], "Certificate")
            check.eq(call_home["spec"]["uris"], [cert["uriSAN"]])
        for domain in ("EXAMPLE.com", "-example.com", "example..com", "example.com.", "a" * 64 + ".com", longest + "a"):
            cert["uriSAN"] = "spiffe://" + domain + "/maestro/" + identity
            helm(values, defaults=True, error="trust domain")


def test_issued_and_external_server_certificate_secrets():
    values = certificate_values("server", "relay")
    values["certificates"]["server"]["secretName"] = "issued-server"
    for filenames in (("tls.crt", "tls.key"), ("server.pem", "server.key")):
        for issued in (True, False):
            values["certificates"]["server"]["enabled"] = issued
            selected = "issued-server" if issued else "external-server"
            values["tls"] = {
                "serverSecretName": "ignored-server" if issued else selected,
                "clientCASecretName": "client-ca",
                "certFile": filenames[0],
                "keyFile": filenames[1],
            }
            docs = helm(values)
            deployment = one(docs, "Deployment")
            volumes = {v["name"]: v for v in deployment["spec"]["template"]["spec"]["volumes"]}
            secret = volumes["relay-server-tls"]["secret"]
            check.eq(secret["secretName"], selected)
            if issued:
                check.eq(one(docs, "Certificate")["spec"]["secretName"], selected)
                check.eq(
                    secret.get("items"),
                    [dict(key=key, path=path) for key, path in zip(("tls.crt", "tls.key"), filenames)],
                )
                values["tls"]["serverSecretName"] = ""
                helm(values)
            else:
                check.false("items" in secret)
            check.eq(
                volumes["relay-client-ca"]["secret"],
                {"secretName": "client-ca", "items": [{"key": "ca.crt", "path": "ca.crt"}]},
            )
            reloads = deployment["metadata"]["annotations"]["secret.reloader.stakater.com/reload"].split(",")
            check.eq(reloads.count(selected), 1)
            check.eq(reloads.count("client-ca"), 1)
            check.false("ignored-server" in reloads)
            for flag, filename in zip(("cert", "key"), filenames):
                check.true("--tls-" + flag + "-path=/var/run/secrets/relay-tls/" + filename in container(docs)["args"])
            values["tls"]["clientCASecretName"] = selected
            shared = one(helm(values), "Deployment")
            shared_volumes = shared["spec"]["template"]["spec"]["volumes"]
            check.eq(
                next(v for v in shared_volumes if v["name"] == "relay-client-ca")["secret"]["secretName"], selected
            )
            shared_reloads = shared["metadata"]["annotations"]["secret.reloader.stakater.com/reload"].split(",")
            check.eq(shared_reloads.count(selected), 1)
            check.false("client-ca" in shared_reloads)


def test_call_home_certificate_filenames():
    values = call_home_certificate_values()
    values["callHome"] = {
        "enabled": True,
        "address": "server.example.com:9444",
        "authority": "server.example.com",
        "siteID": "site-a",
    }
    for filenames in (("tls.crt", "tls.key", "ca.crt"), ("relay.pem", "relay.key", "relay-ca.pem")):
        values["callHome"].update(zip(("certFile", "keyFile", "rootCAFile"), filenames))
        for issued in (True, False):
            values["certificates"]["callHome"]["agentClient"]["enabled"] = issued
            docs = helm(values)
            pod = one(docs, "Deployment")["spec"]["template"]["spec"]
            secret = next(v["secret"] for v in pod["volumes"] if v["name"] == "maestro-call-home-client-tls")
            if issued:
                check.eq(
                    secret.get("items"),
                    [dict(key=key, path=path) for key, path in zip(("tls.crt", "tls.key", "ca.crt"), filenames)],
                )
            else:
                check.false("items" in secret)
            for flag, filename in zip(("client-cert", "client-key", "root-ca"), filenames):
                check.true(
                    "--maestro-" + flag + "-path=/var/run/secrets/maestro-call-home/" + filename
                    in container(docs)["args"]
                )


def test_call_home_replica_id_validation():
    values = call_home_certificate_values("client")
    cert = values["certificates"]["callHome"]["maestroServer"]
    for replica_id in ("x", "server-0", "x" * 63):
        cert["uriSAN"] = "spiffe://example.com/maestro/replica/" + replica_id
        helm(values, defaults=True)
    for replica_id in ("-x", "x-", "x" * 64):
        cert["uriSAN"] = "spiffe://example.com/maestro/replica/" + replica_id
        helm(values, defaults=True, error="SPIFFE URI")


def test_chart_created_and_external_client_ca_filenames():
    for filename in ("ca.crt", "relay-ca.pem"):
        values = {"tls": {"clientCAFile": filename, "clientCAConfigMap": {"create": True, "caCertificate": "test-ca"}}}
        docs = helm(values)
        check.eq(one(docs, "ConfigMap")["data"]["ca.crt"].strip(), "test-ca")
        pod = one(docs, "Deployment")["spec"]["template"]["spec"]
        volume = next(v for v in pod["volumes"] if v["name"] == "relay-client-ca")
        check.eq(volume["configMap"]["items"], [{"key": "ca.crt", "path": filename}])
        check.true("--client-ca-path=/var/run/secrets/relay-client-ca/" + filename in container(docs)["args"])
        values["tls"]["clientCAConfigMap"]["create"] = False
        pod = one(helm(values), "Deployment")["spec"]["template"]["spec"]
        check.false("items" in next(v for v in pod["volumes"] if v["name"] == "relay-client-ca")["configMap"])


def test_existing_secret_and_configmap_trust_modes():
    docs = helm({"tls": {"clientCASecretName": "existing-trust"}, "metrics": {"serviceMonitor": {"enabled": False}}})
    pod = one(docs, "Deployment")["spec"]["template"]["spec"]
    check.eq(
        next(v for v in pod["volumes"] if v["name"] == "relay-client-ca")["secret"]["secretName"], "existing-trust"
    )
    check.false(any(d["kind"] == "ServiceMonitor" for d in docs))
    values = {"nicoGRPC": {"rootCAConfigMap": {"name": "nico-ca", "create": True, "caCertificate": "test-ca"}}}
    docs = helm(values)
    check.eq(one(docs, "ConfigMap")["metadata"]["name"], "nico-ca")
    check.true("--nico-grpc-root-ca-path=/var/run/secrets/nico-grpc-ca/ca.crt" in container(docs)["args"])
    helm({"nicoGRPC": {"rootCAConfigMap": {"create": True}}}, error="nicoGRPC.rootCAConfigMap.name is required")


def test_optional_vault_resources():
    values = {
        "nicoGRPC": {
            "rootCAConfigMap": {"name": "nico-server-ca"},
            "vaultPKI": {"enabled": True, "vaultAuthMount": "jwt/cluster", "vaultNamespace": "example-vault"},
        },
        "ssa": {
            "secretName": "rotating-ssa",
            "vaultStaticSecret": {"enabled": True, "name": "relay-ssa", "vaultAuthRef": "ssa-auth", "mount": "ssa"},
        },
    }
    docs = helm(values)
    check.eq(one(docs, "VaultAuth")["spec"]["mount"], "jwt/cluster")
    check.eq(one(docs, "VaultAuth")["spec"]["namespace"], "example-vault")
    check.true("--nico-grpc-root-ca-path=/var/run/secrets/nico-grpc-ca/ca.crt" in container(docs)["args"])
    values["nicoGRPC"]["rootCAConfigMap"]["name"] = ""
    helm(values, error="nicoGRPC.rootCAConfigMap.name is required when nicoGRPC.vaultPKI.enabled")
    values["nicoGRPC"]["rootCAConfigMap"]["name"] = "nico-server-ca"
    values["nicoGRPC"]["vaultPKI"]["vaultNamespace"] = ""
    helm(values, error="nicoGRPC.vaultPKI.vaultNamespace is required")
    check.eq(one(docs, "VaultPKISecret")["spec"]["destination"]["name"], "nico-client-tls")
    check.eq(one(docs, "VaultStaticSecret")["spec"]["destination"]["name"], "rotating-ssa")
    check.eq(container(docs)["env"][-1]["valueFrom"]["secretKeyRef"]["name"], "rotating-ssa")
    reloads = one(docs, "Deployment")["metadata"]["annotations"]["secret.reloader.stakater.com/reload"].split(",")
    check.true("rotating-ssa" in reloads)


def test_gateway_and_passthrough_routes():
    values = {
        "gateway": {
            "enabled": True,
            "name": "relay-gateway",
            "restListenerName": "rest",
            "grpcListenerName": "grpc",
            "hostname": "relay.example.com",
            "loadBalancerIP": "192.0.2.10",
        },
        "route": {
            "enabled": True,
            "gatewayName": "relay-gateway",
            "gatewayNamespace": "relay",
            "gatewayListenerName": "rest",
            "hostname": "relay.example.com",
            "grpc": {
                "enabled": True,
                "gatewayName": "relay-gateway",
                "gatewayNamespace": "relay",
                "gatewayListenerName": "grpc",
                "hostname": "relay.example.com",
            },
        },
    }
    docs = helm(values)
    gateway = one(docs, "Gateway")
    check.eq([item["tls"]["mode"] for item in gateway["spec"]["listeners"]], ["Passthrough", "Passthrough"])
    check.eq(one(docs, "DNSEndpoint")["spec"]["endpoints"][0]["targets"], ["192.0.2.10"])
    one(docs, "EnvoyProxy")
    routes = [d for d in docs if d["kind"] == "TLSRoute"]
    check.eq(sorted(d["spec"]["rules"][0]["backendRefs"][0]["port"] for d in routes), [8443, 9443])
    listeners = {item["name"]: item["port"] for item in gateway["spec"]["listeners"]}
    for route in routes:
        parent = route["spec"]["parentRefs"][0]
        check.eq(parent["name"], gateway["metadata"]["name"])
        check.eq(parent["namespace"], "relay")
        check.eq(listeners[parent["sectionName"]], route["spec"]["rules"][0]["backendRefs"][0]["port"])
    helm({"gateway": {"enabled": True}}, error="gateway.")


if __name__ == "__main__":
    run_suite(globals())
