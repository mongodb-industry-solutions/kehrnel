"""Exercise the installed wheel from a temporary directory, without source imports."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
TESTS = [
    "tests/unit/test_runtime_build_identity.py",
    "tests/unit/test_openehr_simplified_formats.py",
    "tests/unit/test_openehr_simplified_rm_contract.py",
    "tests/unit/test_openehr_simplified_form_compatibility.py",
    "tests/unit/test_openehr_simplified_template_defaults.py",
    "tests/unit/test_openehr_structured_conformance.py",
    "tests/unit/test_openehr_stored_reads.py",
    "tests/integration/test_openehr_stored_reads_integration.py",
    "tests/unit/test_openehr_spec_mappings.py",
    "tests/unit/test_openehr_context_contract.py",
    "tests/unit/test_openehr_structure_metadata.py",
    "tests/unit/test_openehr_simplified_paths.py",
    "tests/unit/test_openehr_event_offsets.py",
    "tests/unit/test_openehr_query_result_objects.py",
    "tests/integration/test_openehr_rest_integration.py",
    "tests/integration/test_openehr_structured_form_integration.py",
    "tests/integration/test_stored_query_acceptance.py",
    "tests/integration/test_aql_rm_result_objects.py",
    "tests/integration/test_rps_occurrence_end_to_end.py",
]


def main():
    for key in ("AQL_TEST_MONGO_URI", "OPENEHR_REST_TEST_MONGO_URI"):
        if not os.environ.get(key):
            raise SystemExit(f"{key} must name a disposable test MongoDB")
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    env.update(KEHRNEL_SKIP_DOTENV="true", KEHRNEL_AUTH_ENABLED="false",
               MONGODB_URI="mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50&connectTimeoutMS=50")
    with tempfile.TemporaryDirectory(prefix="kehrnel-wheel-test-") as directory:
        shutil.copytree(ROOT / "tests", Path(directory) / "tests",
                        ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
        subprocess.run([sys.executable, "-c", '''
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
import sysconfig
import kehrnel
from fastapi.testclient import TestClient
from kehrnel.api.app import create_app
assert Path(kehrnel.__file__).resolve().is_relative_to(Path(sysconfig.get_path("purelib")).resolve())
assert kehrnel.__version__ == version("kehrnel-core")
with TemporaryDirectory() as state:
    app = create_app(registry_path=str(Path(state) / "registry.json"), bundle_path=str(Path(state) / "bundles"))
    with TestClient(app) as client:
        response = client.get("/health")
        assert response.status_code == 200, response.text
        assert response.json()["version"] == kehrnel.__version__
        assert app.openapi()["info"]["version"] == kehrnel.__version__
print("Installed package and API version:", kehrnel.__version__)
'''], cwd=directory, env=env, check=True)
        subprocess.run([sys.executable, "-m", "pytest", "--import-mode=importlib",
                        "-o", "asyncio_mode=auto", "-q", *TESTS],
                       cwd=directory, env=env, check=True)


if __name__ == "__main__":
    main()
