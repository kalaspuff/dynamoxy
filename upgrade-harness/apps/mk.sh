#!/bin/bash
# mk.sh NAME : an application's directory with the wheel, the guide, the README and the checkers
set -e; d=/tmp/apps/$1; mkdir -p $d/given; cp /tmp/up/whl/*.whl $d/given/; cp /home/agent/workspace/README.md $d/given/
cd $d; uv venv -q --python 3.14 .venv; uv pip install -q --python .venv/bin/python "$(ls given/*.whl)[pydantic]" pytest pytest-asyncio pyright mypy pyrefly ty ministack
.venv/bin/dynamoxy guide > given/GUIDE.md; wc -c given/GUIDE.md
