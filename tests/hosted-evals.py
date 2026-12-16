"""Exercise a packaged server with synthetic reviewers and no live daemon."""
import argparse
import json
import os
import re
import selectors
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path


# The server sees only this stub and Git on PATH. Check the hosted CLI contract
# without forwarding anything to a real provider or logging prompts.
STUB = r'''
import json
import sys

args = sys.argv[1:]
if args[:2] == ["provider", "ls"]:
    print(json.dumps([{"provider": p, "available": True} for p in ("alpha", "beta")]))
elif args[0] == "run":
    assert "order-up.role=review-eval" in args and "order-up.review=eval" in args
    assert "--mode" not in args and "--output-schema" not in args
    assert args[args.index("--cwd") + 1] == "/synthetic/reviewer"
    assert args[args.index("--provider") + 1] in ("alpha", "beta")
    assert "limits.rs" in args[1] and "n <= limit" in args[1] and "requested <= limit" in args[1]
    assert "git diff" not in args[1]
    verdict = {"verdict": "pass", "findings": [], "within_task_scope": True,
               "test_integrity": {"weakened": False, "hardcoded_or_special_cased": False, "notes": ""}}
    print(json.dumps({"output": "```order-up-review\n" + json.dumps(verdict) + "\n```"}))
elif args[0] == "ls":
    print("[]")
else:
    raise SystemExit("unexpected command")
'''


@contextmanager
def serve(binary, root, env, *flags):
    command = [binary, "--listen", "127.0.0.1:0", "--runtime", "remote",
               "--db", root / "runs.sqlite3", *flags]
    with subprocess.Popen(command, cwd=root, env=env, stderr=subprocess.PIPE) as server:
        try:
            # Wait for this child to bind an ephemeral port before making a request.
            with selectors.DefaultSelector() as events:
                events.register(server.stderr, selectors.EVENT_READ)
                output = b""
                deadline = time.monotonic() + 20
                while not (match := re.search(rb"serving \S+ http://127\.0\.0\.1:(\d+)/", output)):
                    if not events.select(max(0, deadline - time.monotonic())):
                        raise TimeoutError("server startup timed out")
                    chunk = os.read(server.stderr.fileno(), 4096)
                    if not chunk:
                        raise RuntimeError(output.decode(errors="replace"))
                    output += chunk
            yield int(match[1])
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    raise
        if server.returncode:
            raise RuntimeError(f"server exited with status {server.returncode}")


def request(port, path, data=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"X-Order-Up-Local": "1", "Content-Type": "application/json"}
        conn.request("GET" if data is None else "POST", "/api/v1/evals/" + path,
                     None if data is None else json.dumps(data), headers)
        response = conn.getresponse()
        body = response.read()
        assert response.status == (200 if data is None else 202), (response.status, body)
        return json.loads(body)
    finally:
        conn.close()


def exercise(binary, root, benchmarks):
    tools = root / "bin"
    tools.mkdir()
    (tools / "git").symlink_to(shutil.which("git"))
    (tools / "paseo").write_text(f"#!{sys.executable}\n" + STUB)
    (tools / "paseo").chmod(0o700)
    env = {"PATH": str(tools), "HOME": str(root), "TMPDIR": str(root),
           "PASEO_HOME": str(root / "paseo")}
    agents = [{"id": p, "label": p} for p in ("alpha", "beta")]
    (root / "agents.json").write_text(json.dumps(agents))
    config = {"runtime": "remote", "state": str(root), "owner": "example",
              "github_write_enabled": False, "remote_paseo_cwd": "/synthetic/reviewer",
              "buzz_agents_file": str(root / "agents.json")}
    (root / "config.json").write_text(json.dumps(config))
    empty = root / "empty"
    empty.mkdir()
    with serve(binary, root, dict(env, ORDER_UP_BENCHMARKS_DIR=str(empty)),
               "--controller", "--read-write", "--config", "config.json") as port:
        ready = request(port, "preflight")
        assert ready["review_eval_blocker"] is None and ready["reviewer_cases"] > 0, ready
        assert ready["benchmark_suites"] == 0 and ready["benchmark_blocker"] == "no_valid_suites", ready
        run = request(port, "run", {
            "kind": "review_eval", "case_id": "descriptive-parameter",
            "baseline_provider": "alpha", "baseline_model": "buzz",
            "challenger_provider": "beta", "challenger_model": "buzz",
        })
        suite = request(port, "catalog")["reviewer_eval"]
        assert run["suite_version"] == str(suite["version"])
        assert run["suite_hash"] == suite["suite_hash"] and re.fullmatch("[0-9a-f]{64}", run["suite_hash"])
        path = "runs/" + run["id"]
        deadline = time.monotonic() + 20
        while request(port, path)["run"]["status"] == "running":
            if time.monotonic() > deadline:
                raise TimeoutError("reviewer run did not finish")
            time.sleep(0.05)
    if benchmarks:
        env["ORDER_UP_BENCHMARKS_DIR"] = str(benchmarks.resolve())
    with serve(binary, root, env, "--read-only") as port:
        recorded = request(port, path)
        result = recorded["run"]
        assert result["status"] == "completed" and result["passed_trials"] == 2, result
        assert result["suite_slug"] == "reviewer-eval-v1" and result["summary_json"]["corpus_version"] == 1
        history = next(item for item in request(port, "runs")["runs"] if item["id"] == run["id"])
        for key in ("suite_slug", "suite_version", "suite_hash"):
            assert result[key] == run[key] == history[key], key
        trials = recorded["trials"]
        assert len(trials) == 2 and all(t["case_id"] == "descriptive-parameter" and t["passed"] for t in trials)
        assert {(t["profile_id"], t["provider"], t["model"]) for t in trials} == {
            ("baseline", "alpha", "buzz"), ("challenger", "beta", "buzz")}
        assert request(port, "preflight")["review_eval_blocker"] == "read_only"
        suites = request(port, "catalog")["benchmark_suites"]
        core = [s for s in suites if s["slug"] == "order-up-core"]
        assert len(core) == 1 and len(core[0]["tasks"]) >= 3, suites
    assert not list(root.glob("order-up-benchmarks-*")), "temporary suite survived shutdown"
    print("PASS hosted reviewer scores survived restart, benchmark suite discovered separately")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("--benchmarks", type=Path, help="mount a suite tree for unpackaged binaries")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        exercise(args.server.resolve(), Path(directory), args.benchmarks)
