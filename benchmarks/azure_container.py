"""Generate the private, one-shot Azure Container Instances benchmark manifest."""

import argparse
import base64
import io
import tarfile
from pathlib import Path
import json

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--region", required=True)
parser.add_argument("--source-url", required=True, help="Public GitHub tarball of the application revision")
parser.add_argument("--output", required=True, type=Path)
args = parser.parse_args()

root = Path(__file__).resolve().parent.parent
files = ["benchmarks/async_throughput.py", "benchmarks/locust_sweep.py", "benchmarks/locust/locustfile.py"]
archive = io.BytesIO()
with tarfile.open(fileobj=archive, mode="w:gz") as tar:
    for name in files:
        tar.add(root / name, arcname=name)
overlay = base64.b64encode(archive.getvalue()).decode()
measure = r"""
set -o pipefail
.venv/bin/python benchmarks/async_throughput.py --sizes 1024 --count 1000 --repetitions 3 --output integrity.json >integrity.log 2>&1
.venv/bin/python benchmarks/locust_sweep.py --users 1 8 32 128 256 --seconds 10 --repetitions 3 --output saturation >saturation.log 2>&1
.venv/bin/python -m cProfile -o load.prof benchmarks/locust_sweep.py --users 128 --seconds 15 --repetitions 1 --output profile >profile.log 2>&1
.venv/bin/python - <<'PY'
import csv, json, math, pathlib, pstats, statistics
runs = json.loads(pathlib.Path("integrity.json").read_text())["runs"]
for run in runs:
    print("integrity", run["records"], round(run["records"] / run["elapsed_seconds"], 1),
          round(sorted(run["receive_ns"])[math.ceil(len(run["receive_ns"]) * .95)-1]/1e6, 2))
for path in sorted(pathlib.Path("saturation").glob("*_stats.csv")):
    with path.open() as fp:
        row = next(csv.DictReader(fp))
    print(path.name, *(round(float(row[key]),2) for key in
          ("Request Count","Failure Count","Requests/s","50%","95%","99%")))
pstats.Stats("load.prof").strip_dirs().sort_stats("time").print_stats(12)
PY
"""
script = """set -eu
mkdir -p /var/tmp/pylogstream-bench
cd /var/tmp/pylogstream-bench
trap 'code=$?; if [ "$code" -ne 0 ]; then for f in install.log integrity.log saturation.log profile.log; do if [ -f "$f" ]; then tail -12 "$f"; fi; done; fi' EXIT
python -c 'import os, urllib.request; urllib.request.urlretrieve(os.environ["PYLOG_SOURCE_URL"], "source.tar.gz")'
tar -xzf source.tar.gz --strip-components=1
""" + f"printf %s '{overlay}' | base64 -d | tar -xz\n" + """python -m venv .venv
.venv/bin/python -m pip --disable-pip-version-check install ./protocol ./broker ./controller ./client 'locust==2.44.4' >install.log 2>&1
echo "environment"
python --version
cat /sys/fs/cgroup/cpu.max || true
""" + measure
manifest = {
    "apiVersion": "2023-05-01",
    "name": "pylogstream-benchmark",
    "location": args.region,
    "type": "Microsoft.ContainerInstance/containerGroups",
    "properties": {
        "osType": "Linux", "restartPolicy": "Never",
        "containers": [{"name": "bench", "properties": {
            "image": "docker.io/library/python:3.12-slim",
            "command": ["/bin/bash", "-c", script],
            "environmentVariables": [{"name": "PYLOG_SOURCE_URL", "value": args.source_url}],
            "resources": {"requests": {"cpu": 2, "memoryInGB": 4}},
        }}],
    },
}
args.output.write_text(json.dumps(manifest))
