"""Structural validation of the Kubernetes manifests (no cluster needed).

Catches the mistakes that actually break deploys: missing probes/resources,
root containers, mutable :latest tags, and secrets committed in plain text.
"""

from __future__ import annotations

import pathlib
import sys

import yaml

EXPECTED_KINDS = {
    "Namespace",
    "ConfigMap",
    "Deployment",
    "Service",
    "HorizontalPodAutoscaler",
    "NetworkPolicy",
}


def main(path: str = "k8s/telemetry.yaml") -> int:
    docs = [d for d in yaml.safe_load_all(pathlib.Path(path).read_text()) if d]
    kinds = {d["kind"] for d in docs}
    missing = EXPECTED_KINDS - kinds
    assert not missing, f"missing kinds: {missing}"
    assert "Secret" not in kinds, "secrets must not be committed"

    deployment = next(d for d in docs if d["kind"] == "Deployment")
    pod = deployment["spec"]["template"]["spec"]
    assert pod["securityContext"]["runAsNonRoot"] is True
    for container in pod["containers"]:
        assert ":latest" not in container["image"], "pin image tags"
        assert "readinessProbe" in container
        assert "livenessProbe" in container
        resources = container["resources"]
        assert resources["requests"]["cpu"] and resources["limits"]["memory"]
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["securityContext"]["readOnlyRootFilesystem"] is True
    print(f"manifests OK: {len(docs)} documents, kinds={sorted(kinds)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
