"""Checks for the temporary mounted-folder verification branch."""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


BASE = "fd3ad51bc307a177ad13fe66a9a89d2f899e353d"
FEATURE = "d683f126e342b5d16ba49244f31b10eaa43aee4c"
CONNECTOR = "internal/syncer/connector"
CONNECTOR_TESTS = {
    "TestLocalFolderExportSelection", "TestLocalFolderFetchMatchesListedRevision",
    "TestLocalFolderFetchRejectsRetiredExport", "TestLocalFolderSyncRechecksMountOnFullBatch",
    "TestLocalFolderResumeAndPruneInventory", "TestLocalFolderPruneRechecksMountBeforeEOF",
    "TestLocalFolderPruneSkipsSymlinks", "TestLocalFolderPruneRejectsIncompleteDirectoryWalk",
    "TestLocalFolderRenameChangesPathIdentity", "TestLocalFolderPruneRequiresDeletionSetting",
}
FULL_TESTS = {
    CONNECTOR: CONNECTOR_TESTS,
    "internal/syncer": {
        "TestLocalFolderWorkerRefreshesPreservedTimeEdits", "TestLocalFolderWorkerPrunesOnlyCompleteExports",
        "TestLocalFolderWorkerHonorsPruneOptOutAfterScheduling", "TestLocalFolderWorkerRejectsForeignDataset",
    },
    "internal/service": {
        "TestLocalFolderConnectorSettingsUseTheActiveTenant", "TestLocalFolderRebuildChecksMountBeforeCleanup",
    },
    "internal/handler": {"TestConnectorHandlerCreateConnectorMapsErrors"},
    "internal/service/document": {"TestLocalFolderRevisionPreservesDocumentLabels"},
}


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def checkout():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    if not event["repository"]["fork"] or event["ref"] != "refs/heads/verify/mounted-folder-source":
        sys.exit("This workflow only verifies the dedicated branch in a fork.")
    subprocess.run(["git", "fetch", "--no-tags", "--depth=1", "origin", FEATURE, BASE], check=True)
    subprocess.run(["git", "checkout", "--detach", FEATURE], check=True)
    if output("git", "rev-parse", "HEAD") != FEATURE:
        sys.exit("The checked-out source differs from the pinned feature commit.")
    print(f"Testing published feature {FEATURE} against {BASE}", flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print(f"Feature commit `{FEATURE}`. Comparison base `{BASE}`.", file=summary)


def check_results(log, expected):
    passed = set()
    for line in Path(log).read_text().splitlines():
        if not line.startswith("{"):
            continue
        entry = json.loads(line)
        if entry.get("Action") == "pass" and entry.get("Test"):
            passed.add((entry["Package"], entry["Test"]))
    missing = sorted((f"ragflow/{pkg}", test) for pkg, tests in expected.items() for test in tests
                     if (f"ragflow/{pkg}", test) not in passed)
    if missing:
        sys.exit(f"Missing required passing Go tests (skips do not count): {missing}")
    print(f"Confirmed {sum(map(len, expected.values()))} required top-level tests passed.", flush=True)


def declaration(path, pattern):
    matches = re.findall(pattern, Path(path).read_text(), flags=re.MULTILINE | re.DOTALL)
    if len(matches) != 1:
        sys.exit(f"Expected one matching production declaration in {path}, found {len(matches)}")
    return matches[0]


def formatting():
    changed = subprocess.check_output(["git", "diff", "-z", "--name-only", "--diff-filter=ACMR", BASE, "HEAD", "--", "*.go"])
    names = [os.fsdecode(name) for name in changed.split(b"\0") if name]
    if not names:
        sys.exit("No changed Go files found at the feature commit.")
    result = subprocess.run(["gofmt", "-d", *names], capture_output=True)
    sys.stdout.buffer.write(result.stdout)
    sys.stdout.buffer.flush()
    sys.stderr.buffer.write(result.stderr)
    sys.stderr.buffer.flush()
    if result.returncode:
        sys.exit(result.returncode)
    if result.stdout:
        sys.exit("The preceding gofmt diff is required.")


def isolated():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        sources = [f"{CONNECTOR}/{f}.go" for f in ("local_folder", "local_folder_test", "interface", "models")]
        sources.extend(("internal/utility/file.go", "internal/utility/truncate.go"))
        for name in sources:
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(name, target)

        # Copy the exact declarations the connector uses from packages that otherwise bring
        # in unrelated providers, services and native libraries.
        def function(path, name):
            return declaration(path, rf"^func {name}\(.*?^\}}")

        http = "internal/common/http.go"
        envs = "internal/common/environments.go"
        common = root / "internal/common"
        common.mkdir()
        pieces = ['package common\nimport ("os"; "strconv"; "strings")\nconst (',
                  declaration(http, r"^[ \t]*DefaultMaxDocumentUploadBytes[^\n]*"),
                  declaration(envs, r"^[ \t]*EnvMaxDocumentUploadSize[^\n]*"), ")",
                  function(envs, "GetEnv"), function(http, "GetMaxDocumentUploadBytes"), function(http, "getMaxConfiguredBytes")]
        (common / "limits.go").write_text("\n".join(pieces) + "\n")
        helpers = ['package connector\nimport ("encoding/hex"; "errors"; "github.com/zeebo/xxh3")',
                   declaration(f"{CONNECTOR}/rest_api.go", r"^var ErrPruneUnsupported = [^\n]+"),
                   function(f"{CONNECTOR}/fingerprint.go", "contentFingerprint")]
        (root / CONNECTOR / "helpers.go").write_text("\n".join(helpers) + "\n")
        config = json.loads(output("go", "mod", "edit", "-json"))
        required = {r["Path"]: r["Version"] for r in config["Require"]}
        modules = ("github.com/zeebo/xxh3", "github.com/klauspost/cpuid/v2", "golang.org/x/sys")
        deps = "\n".join(f"{m} {required[m]}" + ("" if i == 0 else " // indirect") for i, m in enumerate(modules))
        (root / "go.mod").write_text(f'module ragflow\ngo {config["Go"]}\nrequire (\n{deps}\n)\n')
        shutil.copyfile("go.sum", root / "go.sum")
        log = root / "go-test.jsonl"
        with log.open("w") as stream:
            result = subprocess.run(["go", "test", "-mod=readonly", "-json", "-race", "-count=1",
                                     "-run", "^TestLocalFolder", f"./{CONNECTOR}"], cwd=root, stdout=stream)
        print(log.read_text(), end="")
        result.check_returncode()
        check_results(log, {CONNECTOR: CONNECTOR_TESTS})


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "checkout":
        checkout()
    elif mode == "format":
        formatting()
    elif mode == "isolated":
        isolated()
    elif mode == "full-results":
        check_results(sys.argv[2], FULL_TESTS)
    else:
        sys.exit(f"Unknown verification mode: {mode}")
