#!/bin/bash
# ./check.sh ENV : tests, mypy --strict and pyright (strict) with the environment's dynamoxy
cd "$(dirname "$0")"; E=$1
$E/bin/python -m pytest -q -n 2 tests > /tmp/up/check-$$-t 2>&1 & $E/bin/mypy shop tests examples > /tmp/up/check-$$-m 2>&1 & $E/bin/pyright --pythonpath $E/bin/python shop tests examples > /tmp/up/check-$$-p 2>&1 & wait
for f in t m p; do echo "=== $f"; tail -${LINES_:-25} /tmp/up/check-$$-$f; done
