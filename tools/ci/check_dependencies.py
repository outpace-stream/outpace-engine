"""Check workspace publication and dependency boundaries without building targets."""

from collections import deque
import json
from pathlib import Path
import subprocess
import sys


def role(package, root):
    name = package["name"]
    if name in {"engine", "engine-ffi", "fuzz-invariants"} or Path(
        package["manifest_path"]
    ).is_relative_to(root / "tools"):
        return "consumer"
    if name == "tvbus" or name.startswith("acestream-"):
        return "network"
    return "shared"


def violations(metadata):
    root = Path(metadata["workspace_root"])
    packages = {p["id"]: p for p in metadata["packages"]}
    members = metadata["workspace_members"]
    roles = {key: role(packages[key], root) for key in members}
    # Cargo combines kinds and target predicates for the same package pair.
    # Keep an edge if any platform uses it outside development.
    graph = {
        node["id"]: [
            dep["pkg"]
            for dep in node["deps"]
            if any(kind["kind"] in (None, "build") for kind in dep["dep_kinds"])
        ]
        for node in metadata["resolve"]["nodes"]
    }
    for key in members:
        if packages[key]["publish"] != []:
            yield f"{packages[key]['name']}: set publish = false"
        if roles[key] != "shared":
            continue
        # Traverse consumers and non-members too. A dependency alias or an
        # external package with a workspace name must not change its identity.
        queue = deque([(key,)])
        seen = {key}
        while queue:
            path = queue.popleft()
            for dep in graph[path[-1]]:
                if dep in seen:
                    continue
                seen.add(dep)
                if roles.get(dep) == "network":
                    names = " -> ".join(packages[p]["name"] for p in (*path, dep))
                    yield f"shared crate depends on a network implementation: {names}"
                else:
                    queue.append((*path, dep))


def main():
    result = subprocess.run(
        [
            "cargo",
            "metadata",
            "--format-version=1",
            "--locked",
            "--offline",
            "--all-features",
        ],
        cwd=Path(__file__).resolve().parents[2],
        stdout=subprocess.PIPE,
    )
    if result.returncode:
        return result.returncode
    errors = list(violations(json.loads(result.stdout)))
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
