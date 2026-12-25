# Copyright 2026 Yu Lei <leiysky@outlook.com>
#
# Licensed under the Goose Community License 1.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License in the LICENSE file at the
# root of this repository.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Regression tests for the strict M2-A benchmark gate."""

import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

from tpcch import completed_transactions, goose_rows, release_gate, rows_equal, typed_rows


class ReleaseGate(unittest.TestCase):
    def setUp(self):
        self.runs = [
            {"s1_profile": profile, "catchup_s": 1.99999, "oltp_tx": 1,
             "queries": [{"query": f"Q{i:02}", "duckdb": "PASS", "goose": "PASS"}
                         for i in range(1, 23)]}
            for profile in ("zero", "s3-standard", "s3-express")
        ]

    def test_publish_requires_verified_commit_and_archives(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/release.yml").read_text()
        verify, publish = workflow.split("\n  publish:\n")
        self.assertIn("needs: [build, verify]", publish)
        for gate in ("cargo +stable test --locked --workspace", "tests/e2e/run.py",
                     "tests/e2e/tls.py", "bash tests/e2e/release.sh receipts"):
            self.assertIn(gate, verify.split("\n  verify:\n")[1])
        # Run the actual final check from the workflow. A missing or stale
        # output and a different archive must each prevent publication.
        check = textwrap.dedent(publish.split("run: |\n", 1)[1].split("      - name:", 1)[0])
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / "candidate.tar.gz"
            archive.write_bytes(b"verified")
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            manifest = hashlib.sha256(f"{digest}  {archive.name}\n".encode()).hexdigest()

            def allowed(commit, receipt):
                env = dict(os.environ, GITHUB_SHA="new", VERIFIED_COMMIT=commit, VERIFIED_ARCHIVES=receipt)
                return subprocess.run(["bash", "-c", check], cwd=tmp, env=env, capture_output=True).returncode == 0

            self.assertTrue(allowed("new", manifest))
            self.assertFalse(allowed("old", manifest))
            self.assertFalse(allowed("new", ""))
            archive.write_bytes(b"changed")
            self.assertFalse(allowed("new", manifest))

    def test_empty_goose_result_requires_exact_projection(self):
        header = "v0\tv1\tv2\n"
        self.assertEqual(goose_rows("Q22", header), [])
        self.assertEqual(goose_rows("Q22", header + "VA\tV1\tV100.00\n"), [["VA", "V1", "V100.00"]])
        for malformed in ("", "diagnostic", "v0\tv1", "v0\tv1\tv1", "v0\tv1\tv3",
                          header * 2, header + "VA\tV1", header + "\n"):
            with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                goose_rows("Q22", malformed)

    def test_headerless_single_row_is_never_empty(self):
        with self.assertRaises(ValueError):
            goose_rows("Q22", "VA\tV1\tV100.00\n")

    def test_lag_is_strict_and_unrounded(self):
        self.assertTrue(release_gate(self.runs, 2)["passed"])
        self.runs[1]["catchup_s"] = 2.0
        self.assertFalse(release_gate(self.runs, 2)["passed"])

    def test_incomplete_or_duplicate_matrix(self):
        self.assertFalse(release_gate(self.runs[1:], 2)["passed"])
        self.runs[2]["queries"][0]["query"] = "Q22"
        self.assertFalse(release_gate(self.runs, 2)["passed"])

    def test_preserve_null_text_and_whitespace(self):
        for a, b in [(None, ""), ("NULL", ""), ("None", "null"), (" ", ""), ("01", "1")]:
            self.assertFalse(rows_equal([[a]], [[b]], None)[0])
        self.assertEqual(typed_rows("Q20", [["N", "V"], ["VNULL", "V01"]]),
                         [[None, ""], ["NULL", "01"]])

    def test_decimal_context_is_not_a_rounding_rule(self):
        a, b = (typed_rows("Q06", [[f"V1000000000000000000000000000{i}"]]) for i in [1, 2])
        self.assertFalse(rows_equal(a, b, None)[0])
        self.assertTrue(rows_equal(typed_rows("Q06", [["V1.000"]]), typed_rows("Q06", [["V1"]]), None)[0])

    def test_workload_must_succeed(self):
        for count in (0, None, -1, False):
            self.runs[0]["oltp_tx"] = count
            self.assertFalse(release_gate(self.runs, 2)["passed"])
        for output in ("", "number of transactions actually processed: 0",
                       "number of transactions actually processed: 4\nnumber of failed transactions: 1"):
            with self.assertRaises(ValueError):
                completed_transactions(output)

    def test_wrong_or_missing_queries(self):
        for i, query in enumerate(self.runs[0]["queries"]):
            query["query"] = f"fake{i}"
        self.assertFalse(release_gate(self.runs, 2)["passed"])
        self.runs[0]["queries"].pop()
        self.assertFalse(release_gate(self.runs, 2)["passed"])
        self.assertFalse(release_gate([], 2)["passed"])

    def test_one_cent_difference_is_a_gate_failure(self):
        self.assertFalse(rows_equal([["69630.11"]], [["69630.10"]], None)[0])
        self.runs[0]["queries"][16]["goose"] = "DIFF"
        result = release_gate(self.runs, 2)
        self.assertEqual(result["matches"], "131/132")
        self.assertFalse(result["passed"])


if __name__ == "__main__":
    unittest.main()
