#!/usr/bin/env python3
"""Worker-side endpoint for one enrolled repository. Run only in a trusted worker."""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def run(*args, data=None):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, check=True).stdout


def sha(value):
    require(re.fullmatch("[0-9a-f]{40}", value), "Invalid commit ID")
    return value


def check_advertisement():
    """Check the server's actual push advertisement, including ref deletion."""
    if sys.argv[1:] == ["order-up-probe"]:
        return
    raw = sys.stdin.buffer.read()
    previous = os.environ["LAND_PREVIOUS_HOOK"]
    if previous:
        subprocess.run([previous, *sys.argv[1:]], input=raw, check=True)
    updates = [line.split() for line in raw.decode().splitlines()]
    require(len(updates) == 1 and len(updates[0]) == 4, "Expected exactly one update")
    _, new, target, old = updates[0]
    require((new, target, old) == (os.environ["LAND_NEW"], os.environ["LAND_TARGET"],
                                  os.environ["LAND_OLD"]), "Target changed")
    current = run("git", "ls-remote", "--refs", "--", os.environ["LAND_REMOTE"],
                  os.environ["LAND_SOURCE_REF"]).decode().split("\t")[0]
    require(current == os.environ["LAND_SOURCE_SHA"], "Source moved before push")


def main():
    action, remote, *args = sys.argv[1:]
    require(remote == os.environ["LAND_REMOTE"] and not remote.startswith("-"), "Wrong repository")
    target = os.environ["LAND_TARGET"]
    prefix = os.environ["LAND_SOURCE_PREFIX"]
    require(target.startswith("refs/heads/") and prefix.startswith("refs/heads/") and
            len(prefix) > len("refs/heads/") and not target.startswith(prefix), "Unsafe branch policy")
    run("git", "check-ref-format", target)

    def tip(ref):
        return run("git", "ls-remote", "--refs", "--", remote, ref).decode().split("\t")[0]

    def source_ref(ref):
        require(ref.startswith(prefix) and ref != target, "Source branch outside allowed prefix")
        run("git", "check-ref-format", ref)

    if action == "sign":
        base, source = map(sha, args)
        raw = sys.stdin.buffer.read()
        headers, _, _ = raw.partition(b"\n\n")
        require([line for line in headers.splitlines() if line.startswith(b"parent ")] ==
                [b"parent " + base.encode()] and tip(target) == base, "Wrong parent")
        require(re.fullmatch(rb"tree [0-9a-f]{40}\nparent [0-9a-f]{40}\nauthor [^\n]+\ncommitter [^\n]+",
                             headers), "Expected unsigned commit")
        sys.stdout.buffer.write(run("ssh-keygen", "-Y", "sign", "-f", os.environ["LAND_SIGNING_KEY"],
                                    "-n", "git", data=raw))
        return

    if action == "publish":
        candidate, bundle, ref = args
        source_ref(ref)
    else:
        base, source, candidate, bundle, *extra = args
        sha(base)
        sha(source)
        require(action in ("verify", "push"), "Unknown action")
    sha(candidate)
    require(Path(bundle).is_absolute(), "Expected a private, staged bundle")
    with tempfile.TemporaryDirectory() as directory:
        repo = Path(directory) / "repo"
        run("git", "init", "-q", "--bare", repo)

        def git(*params):
            return run("git", "-C", repo, *params).decode().strip()

        git("fetch", "-q", "--no-tags", "--", bundle, "HEAD")
        require(git("rev-parse", "FETCH_HEAD^{commit}") == candidate, "Bundle head mismatch")
        if action == "publish":
            git("push", "--force-with-lease=" + ref + ":", "--", remote, candidate + ":" + ref)
            return
        require(git("show", "-s", "--format=%P", candidate) == base, "Wrong candidate parent")
        git("-c", "gpg.format=ssh", "-c", "gpg.ssh.allowedSignersFile=" + os.environ["LAND_SIGNERS"],
            "verify-commit", candidate)
        receipt = Path(os.environ["LAND_RECEIPTS"]) / candidate
        if action == "verify":
            # This dispatcher sends a sealed copy to an isolated, credential-free verifier.
            require(tip(target) == base, "Target moved")
            dispatcher = os.environ["LAND_VERIFIER"]
            require(Path(dispatcher).is_absolute(), "Expected a trusted verifier dispatcher")
            result = run(dispatcher, bundle, base, candidate)
            require(result.strip() == candidate.encode(), "No matching verification result")
            receipt.write_text(base + " " + source, encoding="ascii")
            print(candidate)
            return
        branch, ref, mode = extra
        source_ref(ref)
        require(branch == target and tip(target) == base and tip(ref) == source, "Ref changed")
        expected_base, reviewed_source = receipt.read_text(encoding="ascii").split()
        require(expected_base == base and 0 <= time.time() - receipt.stat().st_mtime <= 1800,
                "Missing or expired verification")
        if mode == "head":
            require(source == reviewed_source, "Source head changed")
            git("push", "--force-with-lease=" + ref + ":" + source, "--", remote, candidate + ":" + ref)
        else:
            require(mode == "base" and source in (reviewed_source, candidate), "Unexpected base update")
            # Keep the guard outside repo/hooks. A deployment hook can itself
            # delegate to repo/hooks/pre-push, which must not recurse into us.
            hook = Path(directory) / "guard" / "pre-push"
            hook.parent.mkdir(exist_ok=True)
            old_hook = Path(git("rev-parse", "--path-format=absolute", "--git-path", "hooks/pre-push"))
            # Preserve any existing deployment hook before checking our own guard.
            os.environ["LAND_PREVIOUS_HOOK"] = str(old_hook) if os.access(old_hook, os.X_OK) else ""
            with hook.open("x", encoding="utf8") as file:
                file.write('#!/usr/bin/env python3\nimport runpy, os\n'
                           'runpy.run_path(os.environ["LAND_PROGRAM"])["check_advertisement"]()\n')
            hook.chmod(0o700)
            os.environ.update(LAND_PROGRAM=str(Path(__file__).resolve()), LAND_NEW=candidate, LAND_OLD=base,
                              LAND_SOURCE_REF=ref, LAND_SOURCE_SHA=source)
            guard = "core.hooksPath=" + str(hook.parent)
            git("-c", guard, "hook", "run", "pre-push", "--", "order-up-probe")
            git("-c", guard, "push", "--", remote, candidate + ":" + target)


if __name__ == "__main__":
    main()
