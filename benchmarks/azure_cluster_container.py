"""Generate a private, one-shot container for the multi-broker benchmark."""

import argparse
import base64
import json
import shlex
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--region", required=True)
parser.add_argument("--source-url", required=True, help="Public tarball of the application revision")
parser.add_argument("--output", required=True, type=Path)
parser.add_argument("--cpu", type=int, default=2)
parser.add_argument("--name", default="pylogstream-cluster")
parser.add_argument("--publishers", nargs="+", type=int, default=[1, 4, 12, 24])
parser.add_argument("--seconds", type=int, default=8)
parser.add_argument("--cycles", type=int, default=3)
parser.add_argument("--shared-bootstrap", action="store_true")
args = parser.parse_args()
if min(args.cpu, args.seconds, *args.publishers) < 1 or args.cycles < 0:
    parser.error("use positive CPU, duration and publisher counts, and nonnegative cycles")
load_args = shlex.join([
    "--publishers", *map(str, args.publishers), "--seconds", str(args.seconds),
    "--cycles", str(args.cycles),
    *(["--shared-bootstrap"] if args.shared_bootstrap else []),
])
overlay = base64.b64encode(Path(__file__).with_name("cluster_load.py").read_bytes()).decode()
script = r"""
set -euo pipefail
mkdir /tmp/pylog-cluster
cd /tmp/pylog-cluster
trap 'status=$?; if [ "$status" -ne 0 ]; then for log in install.log run.log; do if [ -f "$log" ]; then tail -25 "$log"; fi; done; fi' EXIT
python -c 'import os, urllib.request; urllib.request.urlretrieve(os.environ["PYLOG_SOURCE_URL"], "source.tgz")'
tar -xzf source.tgz --strip-components=1
printf %s 'PYLOG_OVERLAY' | base64 -d > benchmarks/cluster_load.py
python -m venv .venv
.venv/bin/python -m pip --disable-pip-version-check install ./protocol ./broker ./controller ./client >install.log 2>&1
.venv/bin/python --version
.venv/bin/python -u benchmarks/cluster_load.py PYLOG_LOAD_ARGS --output results.json 2>&1 |
    tee run.log | grep --line-buffered '^RESULT '
""".replace("PYLOG_OVERLAY", overlay).replace("PYLOG_LOAD_ARGS", load_args)
manifest = {
    "apiVersion": "2023-05-01",
    "name": args.name,
    "location": args.region,
    "type": "Microsoft.ContainerInstance/containerGroups",
    "properties": {
        "osType": "Linux",
        "restartPolicy": "Never",
        "containers": [{
            "name": "bench",
            "properties": {
                "image": "docker.io/library/python:3.12-slim",
                "command": ["/bin/bash", "-c", script],
                "environmentVariables": [{"name": "PYLOG_SOURCE_URL", "value": args.source_url}],
                "resources": {"requests": {"cpu": args.cpu, "memoryInGB": 2 * args.cpu}},
            },
        }],
    },
}
args.output.write_text(json.dumps(manifest) + "\n")
