#!/bin/bash
# run.sh VERSION script args: VERSION new|main|rel
v=$1; shift
export PYTHONPATH=/tmp/$v/python:/tmp/h:/tmp/h/findings:/tmp/x
exec /tmp/new/.venv/bin/python "$@"
