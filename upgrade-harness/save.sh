#!/bin/bash
# commits and pushes the harness to its own branch (no pull request)
cd /tmp/up/hb && cp /tmp/up/h/*.py /tmp/up/*.sh upgrade-harness/ 2>/dev/null; cp /tmp/up/h/*.md upgrade-harness/ 2>/dev/null
git add -A upgrade-harness && git commit -q -m "chore: harness that runs 0.8.1 against main: ${1:-update}" -m "Co-authored-by: Carl Oscar Aaro <hello@carloscar.com>" ; git push -q -u origin fctl/1009-upgrade-harness 2>&1 | tail -2; git log --oneline -1
