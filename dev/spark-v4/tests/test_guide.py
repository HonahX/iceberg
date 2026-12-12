# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License").  You may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Offline checks for the Spark V4 guide. Run with python3 dev/spark-v4/tests/test_guide.py."""

import ast
import re
import subprocess
import unittest
from graphlib import TopologicalSorter
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


GUIDE = Path(__file__).resolve().parents[1]
REPO = GUIDE.parents[1]
PROCEDURES = REPO / "spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/procedures"


class GuidePage(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.links = []
        self.anchors = []
        self.navigation = {}
        self.details = []
        self.detail_anchors = {}
        self.row_links = {}
        self.row = None
        self.cell = None
        self.in_nav = False
        self.text = None
        self.feed(path.read_text(encoding="utf-8"))
        self.close()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "id" in attrs:
            self.anchors.append(attrs["id"])
        if tag == "tr" and attrs.get("id", "").startswith(("op-", "cap-")):
            self.row = self.row_links.setdefault(attrs["id"], {})
        if tag in ("td", "th") and self.row is not None:
            self.cell = attrs.get("class", "").split()
        if tag == "a" and self.cell is not None:
            for group in self.cell or [""]:
                self.row.setdefault(group, []).append(attrs["href"])
        for name in ("href", "src"):
            if name in attrs:
                self.links.append(attrs[name])
        for value in attrs.values():
            self.links.extend(re.findall(r"url\((#[^)]+)\)", value or ""))
        if tag == "nav":
            self.in_nav = True
        if self.in_nav and tag == "a":
            self.navigation[attrs["href"]] = attrs.get("aria-current")
        if tag == "details":
            self.text = []
            self.details.append((attrs.get("id"), self.text))
        if self.text is not None and "id" in attrs:
            self.detail_anchors[attrs["id"]] = self.text

    def handle_endtag(self, tag):
        if tag in ("td", "th"):
            self.cell = None
        if tag == "tr":
            self.row = None
        if tag == "nav":
            self.in_nav = False
        if tag == "details":
            self.text = None
        elif self.text is not None and tag in ("summary", "p"):
            self.text.append("\n")

    def handle_data(self, data):
        if self.text is not None:
            self.text.append(data)


def git(*args):
    return subprocess.check_output(
        ["git", "-c", "log.showSignature=false", "--no-pager", *args],
        cwd=REPO,
        text=True,
    ).strip()


def spark_procedures():
    registry = (PROCEDURES / "SparkProcedures.java").read_text(encoding="utf-8")
    signatures = {}
    classes = re.findall(r"mapBuilder\.put\(\s*(\w+)\.NAME", registry)
    if len(classes) != registry.count("mapBuilder.put("):
        raise ValueError("Found an unrecognized Spark procedure registration")
    for cls in classes:
        source = (PROCEDURES / f"{cls}.java").read_text(encoding="utf-8")
        name = re.search(r'\bNAME\s*=\s*"([^"]+)"', source)[1]
        params = {
            variable: argument + (" (required)" if kind == "required" else "")
            for variable, kind, argument in re.findall(
                r'ProcedureParameter\s+(\w+)\s*=\s*(optional|required)InParameter\(\s*"([^"]+)"',
                source,
            )
        }
        order = re.search(r"new ProcedureParameter\[\]\s*\{([^}]*)\}", source)[1]
        signatures[name] = [
            params[key.strip()] for key in order.split(",") if key.strip()
        ]
    return signatures


def module(path):
    if path.parts[0] in {"spark", "flink"}:
        return "/".join(path.parts[:2])
    return path.parts[0]


def harness_cases():
    harness = ast.parse((REPO / "dev/spark-v4-e2e.py").read_text(encoding="utf-8"))
    return next(
        set(ast.literal_eval(node.value))
        for node in ast.walk(harness)
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "choices" for t in node.targets)
    )


class TestGuide(unittest.TestCase):
    def test_tutorial_covers_stack_and_both_runtimes(self):
        path = GUIDE / "tutorial.html"
        page = GuidePage(path)
        fork = "https://github.com/HonahX/iceberg/"
        for number in range(4, 53):
            self.assertIn(f"{fork}pull/{number}", page.links)
        for version, binary, pin in (
            ("3.5", "2.12", "3.5.10"),
            ("4.0", "2.13", "4.0.5"),
        ):
            self.assertIn(f"pyspark=={pin}", path.read_text())
            self.assertIn(f"iceberg-spark-runtime-{version}_{binary}", path.read_text())
            for name in (
                "SparkBatch",
                "SparkWrite",
                "SparkPositionDeltaWrite",
                "SparkTable",
            ):
                self.assertTrue(
                    any(
                        f"/spark/v{version}/" in url and f"/{name}.java#L" in url
                        for url in page.links
                    ),
                    f"Missing {version} source for {name}",
                )

    def test_tutorial_source_ranges(self):
        page = GuidePage(GUIDE / "tutorial.html")
        sources = [url for url in page.links if "/blob/" in url]
        self.assertTrue(sources)
        for url in set(sources):
            with self.subTest(url=url):
                sha, path, start, end = re.fullmatch(
                    r"https://github.com/HonahX/iceberg/blob/([a-f0-9]{40})/(.+)#L(\d+)-L(\d+)",
                    url,
                ).groups()
                lines = git("show", f"{sha}:{path}").splitlines()
                self.assertTrue(1 <= int(start) <= int(end) <= len(lines))

    def test_local_links_and_navigation(self):
        pages = {p: GuidePage(p) for p in GUIDE.glob("*.html")}
        self.assertIn(GUIDE / "index.html", pages)
        for path, page in pages.items():
            with self.subTest(page=path.name):
                self.assertEqual(set(page.navigation), {p.name for p in pages})
                self.assertEqual(
                    [
                        name
                        for name, current in page.navigation.items()
                        if current == "page"
                    ],
                    [path.name],
                )
                self.assertCountEqual(
                    page.anchors, set(page.anchors), "Duplicate HTML ID"
                )
            for link in page.links:
                with self.subTest(page=path.name, link=link):
                    target = urlsplit(link)
                    if target.scheme or target.netloc:
                        continue
                    dest = (
                        (path.parent / unquote(target.path)).resolve()
                        if target.path
                        else path
                    )
                    self.assertTrue(
                        dest.is_relative_to(REPO) and dest.is_file(), str(dest)
                    )
                    if target.fragment:
                        self.assertIn(
                            dest, pages, "Fragment must identify a guide page"
                        )
                        self.assertIn(unquote(target.fragment), pages[dest].anchors)

    def test_spark_procedure_signatures(self):
        details = GuidePage(GUIDE / "operations.html").details
        names = {name: "".join(text) for name, text in details if name}
        signatures = spark_procedures()
        self.assertTrue(signatures)
        self.assertEqual(set(signatures), set(names))
        for name, expected in signatures.items():
            with self.subTest(procedure=name):
                lines = names[name].splitlines()
                self.assertEqual(lines[0], name)
                arguments = next(line for line in lines if line.startswith("Arguments"))
                self.assertEqual(
                    arguments.split("·", 1)[1].strip().split(", "), expected
                )

    def test_native_guide_examples_match_the_runtime_harness(self):
        page = (GUIDE / "native-metadata.html").read_text(encoding="utf-8")
        examples = re.findall(r"--case ([a-z-]+)", page)
        self.assertCountEqual(
            examples,
            ["adaptive-appends", "metadata-tables", "expiration", "shared-vectors"],
        )
        self.assertFalse(set(examples) - harness_cases())
        for section in ("vectors", "append", "tables", "expire"):
            self.assertIn(section, GuidePage(GUIDE / "native-metadata.html").anchors)
        for title in re.findall(r'<svg[^>]* aria-labelledby="([^"]+)"', page):
            self.assertRegex(page, rf'<title id="{re.escape(title)}">[^<]+</title>')
        self.assertEqual(page.count("<svg "), 3)

    def test_native_guide_covers_manifest_backed_relations(self):
        table_types = (
            REPO / "core/src/main/java/org/apache/iceberg/MetadataTableType.java"
        ).read_text(encoding="utf-8")
        members = re.search(r"enum MetadataTableType\s*\{([^;]+);", table_types)[1]
        names = {name.strip().lower() for name in members.split(",")}
        independent = {"history", "metadata_log_entries", "snapshots", "refs"}
        page = (GUIDE / "native-metadata.html").read_text(encoding="utf-8")
        section = page.split('id="tables"', 1)[1].split("</tbody>", 1)[0]
        documented = set(re.findall(r"<code>([a-z_]+)</code>", section))
        self.assertEqual(names - independent, documented)

    def test_operations_reach_all_capabilities_and_local_commits(self):
        rows = GuidePage(GUIDE / "commit-map.html").row_links
        capabilities = {name for name in rows if name.startswith("cap-")}
        operations = {name for name in rows if name.startswith("op-")}
        self.assertTrue(operations)
        self.assertTrue(capabilities)

        def linked_capabilities(name, *columns):
            return {
                link[1:]
                for column in columns
                for link in rows[name].get(column, [])
                if link.startswith("#cap-")
            }

        # The graph renderer treats each link in these cells as a node ID.
        targets = {"#" + node for node in capabilities}
        for name in operations | capabilities:
            for column in ("basis", "conditional", "depends"):
                for link in rows[name].get(column, []):
                    self.assertIn(link, targets, name)

        dependencies = {
            name: linked_capabilities(name, "depends") for name in capabilities
        }
        self.assertEqual(
            linked_capabilities("op-basic", "basis"),
            {"cap-catalog", "cap-append", "cap-read"},
        )
        self.assertIn(
            "cap-old-deletes", linked_capabilities("op-select", "conditional")
        )
        self.assertIn("cap-expire", dependencies["cap-expire-sql"])
        self.assertIn("cap-incremental", dependencies["cap-stream"])
        reached = set().union(
            *(linked_capabilities(op, "basis", "conditional") for op in operations)
        )
        self.assertLessEqual(reached.union(*dependencies.values()), capabilities)
        for name in reversed(tuple(TopologicalSorter(dependencies).static_order())):
            if name in reached:
                reached.update(dependencies[name])
        self.assertEqual(reached, capabilities, "Unreachable capability")

        drafts = {
            anchor
            for anchor in GuidePage(GUIDE / "review.html").detail_anchors
            if anchor.startswith("patch-")
        }
        linked = {
            link.split("#", 1)[1]
            for name in capabilities
            for links in rows[name].values()
            for link in links
            if link.startswith("review.html#patch-")
        }
        self.assertTrue(drafts)
        self.assertEqual(linked, drafts)

    def test_overview_edges_follow_documented_dependencies(self):
        path = GUIDE / "commit-map.html"
        rows = GuidePage(path).row_links
        edges = re.findall(r'data-from="([^"]+)" data-to="([^"]+)"', path.read_text())
        self.assertTrue(edges)
        for source, target in edges:
            with self.subTest(source=source, target=target):
                column = "basis" if target.startswith("op-") else "depends"
                self.assertIn("#" + source, rows[target][column])

    def test_commit_map_indexes_all_spark_procedures(self):
        links = GuidePage(GUIDE / "commit-map.html").links
        self.assertCountEqual(
            [
                link.removeprefix("operations.html#")
                for link in links
                if link.startswith("operations.html#")
            ],
            spark_procedures().keys(),
        )

    def test_commit_map_scenarios_match_the_runtime_harness(self):
        page = (GUIDE / "commit-map.html").read_text(encoding="utf-8")
        examples = set(re.findall(r"--case\s+([\w-]+)", page))
        self.assertEqual(examples, harness_cases())

    def test_each_implementation_commit_has_a_draft_and_tests(self):
        review = GUIDE / "review.html"
        page = GuidePage(review)
        base = re.search(
            r'data-stack-base="([a-f0-9]{40})"', review.read_text(encoding="utf-8")
        ).group(1)
        # Work in progress can be validated before recording the guide revision.
        path = review.relative_to(REPO).as_posix()
        revision = (
            "HEAD"
            if git("status", "--porcelain", "--", path)
            else git("log", "-1", "--format=%H", "--", path)
        )
        commits = git(
            "rev-list", "--reverse", "--first-parent", f"{base}..{revision}"
        ).splitlines()
        drafts = {}
        for _, parts in page.details:
            lines = "".join(parts).splitlines()
            parsed = re.fullmatch(r"(.+?)\s*·\s*([0-9a-f]{7,40})", lines[0])
            if parsed:
                title, sha = parsed.groups()
                self.assertNotIn(title, drafts)
                self.assertIs(page.detail_anchors.get("patch-" + sha[:9]), parts)
                drafts[title] = (sha, "\n".join(lines[1:]))

        reviewed = []
        for sha in commits:
            changes = git("diff", "--no-renames", "--name-status", sha + "^", sha)
            files = {
                Path(path): status
                for status, path in (
                    line.split("\t", 1) for line in changes.splitlines()
                )
            }
            paths = set(files)
            if all(p.is_relative_to(GUIDE.relative_to(REPO)) for p in paths):
                if review.relative_to(REPO) in paths:
                    self.assertIn(Path(__file__).resolve().relative_to(REPO), paths)
                continue
            title = git("show", "-s", "--format=%s", sha)
            reviewed.append(title)
            with self.subTest(commit=sha[:9], title=title):
                self.assertTrue(title in drafts, f"Missing PR draft for {title}")
                short, draft = drafts[title]
                self.assertTrue(sha.startswith(short), short)
                self.assertRegex(draft, r"Related [^\n]+: https://")
                self.assertIn("Test plan:", draft)
                self.assertIn("**AI Disclosure**", draft)
                for field in (
                    "Model",
                    "Platform/Tool",
                    "Human Oversight",
                    "Prompt Summary",
                ):
                    self.assertRegex(draft, rf"- {field}: \S")

                test_paths = {p for p, status in files.items() if status != "D"}
                tests = {module(p) for p in test_paths if "src/test/" in p.as_posix()}
                if Path("dev/spark-v4-e2e.py") in test_paths:
                    tests.add("spark/v4.1")
                self.assertTrue(tests, "The commit must contain a regression test")
                for owner in {module(p) for p in paths if "src/main/" in p.as_posix()}:
                    expected = {"api", "core"} if owner == "api" else {owner}
                    self.assertTrue(
                        tests & expected, f"Missing {owner} regression test"
                    )
        self.assertTrue(reviewed)
        self.assertEqual(
            list(drafts), reviewed, "Drafts must match the commit series in order"
        )


if __name__ == "__main__":
    unittest.main()
