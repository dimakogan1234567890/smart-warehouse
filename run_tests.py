"""Start the stack and verify normal operation, restart, lag, and node failure."""
import argparse
import json
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True)


def wait(predicate, timeout=180):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if predicate():
                return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Timed out waiting for the stack")


def query(expression):
    url = "http://localhost:9090/api/v1/query?" + urllib.parse.urlencode({"query": expression})
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.load(response)["data"]["result"]


def ready():
    with urllib.request.urlopen("http://localhost:8000/health", timeout=25) as response:
        return response.status == 200


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-faults", action="store_true")
    args = parser.parse_args()
    compose("up", "-d", "--build", "--wait", "--wait-timeout", "1200")
    compose("run", "--rm", "--no-deps", "tests")
    if args.skip_faults:
        return
    restart_product = "RESTART-" + uuid4().hex[:12]
    restart_check = ["run", "--rm", "--no-deps", "-e", f"RESTART_PRODUCT={restart_product}",
                     "tests", "python", "-m", "unittest", "tests.test_e2e.RestartTests", "-v"]
    compose(*restart_check)
    compose("restart", "consumer")
    wait(ready)
    compose(*restart_check)

    try:
        compose("stop", "consumer")
        compose("exec", "-T", "wms", "python", "-m", "app.wms", "burst", "--count", "50")
        wait(lambda: query('sum(consumer_lag{job="lag-exporter"}) > 20'))
        wait(lambda: query('ALERTS{alertname="WarehouseConsumerLag",alertstate="firing"}'))
        print("PASS: lag and alert remain observable while consumer is stopped", flush=True)
    finally:
        compose("start", "consumer")
    wait(ready)
    wait(lambda: query('sum(consumer_lag{job="lag-exporter"}) == 0'))

    try:
        compose("stop", "cassandra-2")
        compose("run", "--rm", "--no-deps", "-e", "FAILOVER_TEST=1", "tests", "python", "-m", "unittest",
                "tests.test_e2e.IntegrationTests.test_failover_consistency_levels", "-v")
    finally:
        compose("start", "cassandra-2")
    compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "600", "cassandra-2")
    compose("exec", "-T", "cassandra-1", "nodetool", "status")
    print("PASS: integration checks completed", flush=True)


if __name__ == "__main__":
    main()
