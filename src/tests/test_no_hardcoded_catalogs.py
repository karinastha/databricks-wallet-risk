import re
from pathlib import Path

# Copied from the bootcamp repo (day_3 SDP-Banking-Pipeline): blocks hard-coded catalog names.
THIS_FILE = Path(__file__).resolve()
ROOT = THIS_FILE.parents[2]  # src/tests/<file> -> repo root

# Folders to scan (databricks.yml is excluded on purpose: targets legitimately define catalog names there)
SCAN_DIRS = ["src", "resources"]
EXTENSIONS = {".sql", ".py"}

# Add a line comment containing this marker to allow a specific exception
ALLOW_MARKER = "allow-hardcoded-catalog"

ENVS = r"(?:dev|test|uat|stg|stage|qa|prod)"
LAYERS = r"(?:bronze|silver|gold|landing)"

PATTERNS = {
    # dev_bronze, dev_gaurav_gold, prod_gold, test_landing, ...
    "env-prefixed catalog name": re.compile(
        rf"(?<![A-Za-z0-9]){ENVS}(?:_[A-Za-z0-9]+)*_{LAYERS}(?![A-Za-z0-9])", re.IGNORECASE
    ),
    # /Volumes/<literal>/... (anything not starting with ${ or {)
    "literal catalog in /Volumes path": re.compile(r"/Volumes/(?!\$\{|\{)[A-Za-z0-9_]+/"),
}


def _files():
    for d in SCAN_DIRS:
        base = ROOT / d
        if base.exists():
            for p in base.rglob("*"):
                if p.is_file() and p.suffix in EXTENSIONS and p.resolve() != THIS_FILE:
                    yield p


def test_scanner_finds_files():
    # Guards against the silent-pass problem: fail if the paths are wrong.
    assert list(_files()), f"No files found to scan under {ROOT}. Check SCAN_DIRS."


def test_no_hardcoded_catalog_names():
    violations = []
    for path in _files():
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if ALLOW_MARKER in line:
                continue
            for label, pattern in PATTERNS.items():
                match = pattern.search(line)
                if match:
                    rel = path.relative_to(ROOT)
                    violations.append(f"{rel}:{lineno}: {label}: '{match.group(0)}'\n    {line.strip()}")

    assert not violations, (
        "Hardcoded catalog names found. Use pipeline configuration "
        "(e.g. ${bronze_catalog}, ${silver_catalog}, ${gold_catalog}, ${env}) instead:\n\n"
        + "\n".join(violations)
    )