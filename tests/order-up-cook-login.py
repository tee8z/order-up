"""Exercise API-key login and probe setup without credentials, sudo, or model calls."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile


source = Path(sys.argv[1]).read_text()
# Load the production functions without executing preflight or command dispatch.
definitions, dispatch = source.split("\npreflight\n", 1)
assert dispatch

cases = [
    ("letters", b"abcdefgh", b"abcdefgh"),
    ("digits", b"0123456789", b"0123456789"),
    ("mixed key", b"sk-test_0123456789ABCDEF", b"sk-test_0123456789ABCDEF"),
    ("printable ASCII", bytes(range(33, 127)), bytes(range(33, 127))),
    ("whitespace", b" \tsk-test-0123456789 \t\r", b"sk-test-0123456789"),
    ("empty", b"", None),
    ("blank", b" \t\r", None),
    ("short", b"1234567", None),
    ("non-ASCII", "sk-test-\u00e9abcdef".encode(), None),
    ("zero-width space", "sk-test-\u200babcdef".encode(), None),
    ("control byte", b"sk-test-\x01abcdef", None),
    ("DEL", b"sk-test-\x7fabcdef", None),
    ("bracketed paste", b"\x1b[200~sk-test-abcdefgh\x1b[201~", None),
]

with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    functions = root / "functions.sh"
    functions.write_text(definitions)
    saved = root / "saved-key"
    probed = root / "probed"
    harness = r'''
set -euo pipefail
manifest=unused
source "$1"
original_locale=$LC_ALL
need_terminal() { :; }
provider_field() { printf '%s\n' fixture-key; }
save_credential() { printf '%s' "$2" > "$SAVED_KEY"; }
model_turn() { : > "$PROBED"; }
login_api_key fixture
[[ $LC_ALL == "$original_locale" ]]
'''
    for locale in ("C", "en_US.UTF-8"):
        env = dict(os.environ, LC_ALL=locale, SAVED_KEY=str(saved), PROBED=str(probed))
        # Refuse to silently lose coverage when the UTF-8 locale is unavailable.
        check = subprocess.run(
            ["bash", "-c", "printf '%s' \"${#1}\"", "bash", "\u00e9"],
            env=env, capture_output=True, check=True,
        )
        assert check.stdout == (b"2" if locale == "C" else b"1"), locale
        for label, pasted, expected in cases:
            saved.unlink(missing_ok=True)
            probed.unlink(missing_ok=True)
            result = subprocess.run(
                ["bash", "-c", harness, "bash", str(functions)],
                input=pasted + b"\n", env=env, capture_output=True,
            )
            context = f"{locale}: {label}"
            if expected is None:
                assert result.returncode != 0, context
                assert b"Nothing was saved" in result.stderr, context
                assert not saved.exists() and not probed.exists(), context
            else:
                assert result.returncode == 0, (context, result.stderr)
                assert saved.read_bytes() == expected, context
                assert probed.exists(), context
        print(f"{locale}: {len(cases)} API-key validation cases passed")

    # Use Python for the verifier fixture: starting a shell would repair a stale
    # PWD automatically and hide the OpenCode client's directory-selection bug.
    verifier = root / "order-up-verifier"
    verifier.write_text(f"#!{sys.executable}\n" + r'''
import os
import sys

assert os.getcwd() == "/tmp", os.getcwd()
assert os.environ.get("PWD") == "/tmp", os.environ.get("PWD")
assert sys.argv[1:] == [
    "opencode-probe", "fixture", "/fixture/opencode", "fixture/model",
    "Reply with exactly the word OK and nothing else.",
], sys.argv[1:]
print("OK")
''')
    verifier.chmod(0o755)
    operator_home = root / "operator-home"
    operator_home.mkdir()
    result = subprocess.run(
        ["bash", "-c", r'''
set -euo pipefail
manifest=unused
source "$1"
original_pwd=$PWD
provider_field() {
  case "$2" in
    adapter) printf '%s\n' opencode ;;
    clientBin) printf '%s\n' /fixture/opencode ;;
    probeModel) printf '%s\n' fixture/model ;;
    *) return 1 ;;
  esac
}
model_turn fixture
[[ $PWD == "$original_pwd" ]]
''', "bash", str(functions)],
        cwd=operator_home,
        env=dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"]),
        capture_output=True,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert b"a model turn through the proxy answered OK" in result.stdout
    print("OpenCode probe: cwd and PWD use /tmp; caller directory preserved")
