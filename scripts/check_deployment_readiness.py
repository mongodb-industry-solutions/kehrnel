"""Verify a deployed build after bounded startup retries (standard library only)."""
import argparse
import http.client
import json
import math
import time
import urllib.request

REQUIRED_ROUTES = {
    "/api/domains/openehr/query/aql/prepare",
    "/api/domains/openehr/query/prepared/{query_id}/execute",
}


def wait_for_readiness(base_url, expected_sha, timeout=180, interval=2):
    if not all(math.isfinite(value) and value > 0 for value in (timeout, interval)):
        raise ValueError("Timeout and interval must be finite and positive")
    deadline = time.monotonic() + timeout
    last_failure = "no response"

    def get_json(path):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Readiness deadline reached")
        with urllib.request.urlopen(base_url.rstrip("/") + path, timeout=min(5, remaining)) as response:
            return json.load(response)

    while time.monotonic() < deadline:
        try:
            health = get_json("/health")
            if not isinstance(health, dict) or health.get("ok") is not True or health.get("build_sha") != expected_sha:
                raise ValueError("Health or deployed revision does not match")
            # Authenticated deployments filter public OpenAPI by package access.
            # New builds advertise this capability only when both POST routes
            # are mounted. Keep the schema fallback for older compatible builds.
            if "prepared-queries" not in health.get("capabilities", []):
                schema = get_json("/openapi.json")
                if not isinstance(schema, dict) or not isinstance(schema.get("paths"), dict) or not REQUIRED_ROUTES.issubset(schema["paths"]):
                    raise ValueError("Prepared-query routes are missing")
            return
        except (OSError, http.client.HTTPException, ValueError) as error:
            # Do not print response bodies or infrastructure details. A connection
            # reset, incomplete body or old build during restart must be retried
            # as a complete request, never appended to a previous JSON response.
            last_failure = type(error).__name__
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(interval, remaining))
    raise RuntimeError(f"Backend readiness timed out after {timeout}s ({last_failure})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-build-sha", required=True)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--timeout", type=float, default=180)
    args = parser.parse_args()
    wait_for_readiness(args.base_url, args.expected_build_sha, timeout=args.timeout)
    print("Verified backend build SHA and prepared-query routes")


if __name__ == "__main__":
    main()
