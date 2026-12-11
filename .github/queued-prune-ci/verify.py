"""Compare the real queued-prune SQLite regression on both pinned upstream trees."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

PACKAGE = "ragflow/internal/syncer"
WORKER = "TestQueuedPruneUsesCurrentConnectorSettings"
CASES = ("disabled", "omitted", "enabled", "legacy_enabled")
TEST = "internal/syncer/prune_settings_test.go"
COORDINATOR = "internal/syncer/task_coordinator.go"


def git(*args):
    return subprocess.check_output(["git", *args])


def note(text):
    print(text, flush=True)
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as stream:
            print(text, file=stream)


def checkout(feature, base):
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    if not event["repository"]["fork"] or event["ref"] != "refs/heads/verify/queued-prune-opt-out":
        raise ValueError("Expected the dedicated verification branch of a fork.")
    if not all(re.fullmatch(r"[a-f0-9]{40}", sha) for sha in (feature, base)):
        raise ValueError("Expected immutable full commit IDs.")
    git("fetch", "--no-tags", "--depth=2", "origin", feature)
    git("checkout", "--detach", feature)
    if git("rev-parse", "HEAD", "HEAD^").decode().splitlines() != [feature, base]:
        raise ValueError("Feature or its parent differs from the pinned comparison.")
    if set(git("diff", "--name-status", base, feature).decode().splitlines()) != {f"A\t{TEST}", f"M\t{COORDINATOR}"}:
        raise ValueError("Expected precisely one production edit and one added regression.")
    note(f"Feature {feature}, baseline {base}.")


def select_tree(mode, feature, base):
    regression = git("cat-file", "blob", f"{feature}:{TEST}")
    path = Path(TEST)
    if mode == "red":
        git("checkout", "--detach", base)
        if path.exists():
            raise ValueError("Baseline already contains the regression.")
        path.write_bytes(regression)
    else:
        # Remove only the exact, untracked overlay this verifier placed on the parent.
        if git("rev-parse", "HEAD").decode().strip() == base and path.exists():
            if path.read_bytes() != regression or git("ls-files", "--", TEST):
                raise ValueError("The baseline regression overlay changed.")
            path.unlink()
        git("checkout", "--detach", feature)
    selected = base if mode == "red" else feature
    if git("rev-parse", "HEAD").decode().strip() != selected or path.read_bytes() != regression:
        raise ValueError("Production commit or regression bytes changed.")
    if git("diff", "--name-only", "HEAD", "--", "internal"):
        raise ValueError("Unexpected tracked edits under internal/.")
    extras = git("ls-files", "--others", "--exclude-standard", "--", "internal/syncer").decode().splitlines()
    if extras != ([TEST] if mode == "red" else []):
        raise ValueError(f"Unexpected syncer overlay: {extras}")


def assess(mode, code, rows):
    states = {row.get("Test", ""): row["Action"] for row in rows if row["Action"] in {"pass", "fail", "skip"}}
    failing = {"disabled", "omitted"} if mode == "red" else set()
    expected = {"": "fail" if failing else "pass", WORKER: "fail" if failing else "pass"}
    for case in CASES:
        name = f"{WORKER}/{case}"
        expected[name] = "fail" if case in failing else "pass"
        if case in failing:
            diagnostics = [match[1] for row in rows if row.get("Test") == name
                           if (match := re.search(r"prune_settings_test\.go:\d+:\s*(.+)", row.get("Output", "")))]
            if sorted(diagnostics) != sorted(["provider opened 1 times, want 0", "deleted [stale], logged 1 removals, want 0"]):
                raise ValueError(f"{name}: expected only the old provider and deletion assertions; got {diagnostics}")
    if mode == "package":
        for name in ("TestCancelStopsRunningSync", "TestSchedulerRequiresBroker", "TestPruneSourceFailureDoesNotDelete"):
            expected[name] = "pass"
    bad = {name: (states.get(name, "not observed"), want) for name, want in expected.items() if states.get(name) != want}
    if bad or (mode != "package" and set(states) != set(expected)):
        raise ValueError(f"wrong or missing package/test terminal events: {bad}; observed {states}")
    if mode != "red":
        note(f"PASS {PACKAGE}.{WORKER} with all four SQLite worker cases.")
    if (code != 0) != bool(failing):
        raise ValueError(f"build.sh exited {code}; inspect the full build log")
    if mode == "red":
        note("RED confirmed on the original worker: disabled and omitted both opened the provider and deleted the stale file. Both opt-in controls passed.")
    elif mode == "green":
        note("GREEN targeted SQLite worker regression and upstream build.sh passed.")
    else:
        count = sum(bool(test) and "/" not in test and status == "pass" for test, status in states.items())
        note(f"PASS full {PACKAGE} package ({count} passing top-level tests) and upstream build.sh.")


def run(mode, feature, base):
    select_tree(mode, feature, base)
    args = ["bash", "build.sh", "--test", "--", "-json", "-timeout", "12m"]
    if mode != "package":
        args.extend(["-run", f"^{WORKER}$"])
    print(f"Running {mode}: {' '.join(args)} ./internal/syncer", flush=True)
    rows = []
    with subprocess.Popen(args + ["./internal/syncer"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            if line.startswith("{"):
                event = json.loads(line)
                if event.get("Package") == PACKAGE:
                    rows.append(event)
    assess(mode, proc.returncode, rows)


if __name__ == "__main__":
    mode = sys.argv[1]
    try:
        if mode == "checkout":
            checkout(os.environ["FEATURE"], os.environ["BASE"])
        elif mode in {"red", "green", "package"}:
            run(mode, os.environ["FEATURE"], os.environ["BASE"])
        else:
            sys.exit(f"Unknown verifier mode: {mode}")
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        note(f"FAIL {mode} verification: {exc}")
        sys.exit(1)
