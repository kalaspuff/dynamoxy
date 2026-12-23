#!/bin/bash
# builds a wheel from the workspace's checked out commit into the "new" venv
set -e
cd /home/agent/workspace; rm -rf /tmp/up/whl; uv build -q --wheel -o /tmp/up/whl
uv pip install -q --python /tmp/up/new/bin/python --reinstall-package dynamoxy "$(ls /tmp/up/whl/*.whl)[pydantic]" boto3
git rev-parse --short HEAD > /tmp/up/new.commit; cat /tmp/up/new.commit; /tmp/up/new/bin/python -I -c "import dynamoxy;print(dynamoxy.__version__, hasattr(dynamoxy.Repository,'rewrite'))"
