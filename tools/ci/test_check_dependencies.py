"""Small Cargo metadata graphs, independent of the installed Rust targets."""

import unittest

from check_dependencies import violations


class DependencyTests(unittest.TestCase):
    def setUp(self):
        self.nodes = {}
        self.data = {
            "workspace_root": "/repo",
            "packages": [],
            "workspace_members": [],
            "resolve": {"nodes": []},
        }
        for name in (
            "future",
            "media",
            "acestream-wire",
            "tvbus",
            "engine",
            "engine-ffi",
            "fuzz-invariants",
        ):
            self.package(name)
        self.tool = self.package("example", "tools")

    def package(self, name, directory="crates"):
        key = f"{directory}/{name}"
        package = {
            "id": key,
            "name": name,
            "manifest_path": f"/repo/{key}/Cargo.toml",
            "publish": [],
        }
        self.data["packages"].append(package)
        if directory != "vendor":
            self.data["workspace_members"].append(key)
        node = {"id": key, "deps": []}
        self.data["resolve"]["nodes"].append(node)
        self.nodes[key if directory == "vendor" else name] = node
        return package

    def edge(self, source, dest, kind=None, target=None):
        kinds = [{"kind": kind, "target": target}]
        self.nodes[source]["deps"].append(
            {"name": "alias", "pkg": self.nodes[dest]["id"], "dep_kinds": kinds}
        )
        return kinds

    def test_allowed_graph(self):
        self.package("tvbus", "vendor")
        self.edge("future", "media")
        self.edge("media", "acestream-wire", "dev")
        self.edge("acestream-wire", "media")
        self.edge("media", "vendor/tvbus")
        self.assertEqual(list(violations(self.data)), [])

    def test_consumers_can_use_networks(self):
        for consumer in ("engine", "engine-ffi", "fuzz-invariants", "example"):
            self.edge(consumer, "acestream-wire")
        self.assertEqual(list(violations(self.data)), [])

    def test_transitive_build_edge(self):
        self.edge("future", "media")
        self.edge("media", "acestream-wire", "build")
        self.assertIn(
            "shared crate depends on a network implementation: future -> media -> acestream-wire",
            list(violations(self.data)),
        )

    def test_consumer_does_not_hide_network_from_shared_crate(self):
        self.edge("future", "engine")
        self.edge("engine", "tvbus")
        self.assertEqual(
            list(violations(self.data)),
            [
                "shared crate depends on a network implementation: future -> engine -> tvbus"
            ],
        )

    def test_target_specific_edge_also_used_in_tests(self):
        kinds = self.edge("future", "tvbus", target="cfg(windows)")
        kinds.insert(0, {"kind": "dev", "target": None})
        self.assertEqual(
            list(violations(self.data)),
            ["shared crate depends on a network implementation: future -> tvbus"],
        )

    def test_consumers_must_also_be_unpublished(self):
        self.tool["publish"] = None
        self.assertEqual(list(violations(self.data)), ["example: set publish = false"])
