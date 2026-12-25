set -o pipefail
cd /home/agent/workspace; export PATH=$PWD/.venv/bin:$PATH
rm -rf /tmp/mut/repo; mkdir -p /tmp/mut/repo; git archive HEAD | tar x -C /tmp/mut/repo; cp python/dynamoxy/_core*.so /tmp/mut/repo/python/dynamoxy/
cd /tmp/mut/repo; export PYTHONPATH=$PWD:$PWD/python
COVERAGE_CORE=ctrace timeout 1500 pytest -q -n 4 --dist worksteal -m "not e2e" -p no:cacheprovider --cov=dynamoxy --cov-branch --cov-context=test --cov-report= --junitxml=/tmp/mut/j3.xml > /tmp/mut/cov.log 2>&1
tail -8 /tmp/mut/cov.log; ls -la .coverage
sed 's/repo3/repo/; s/dur3.json/dur.json/' /tmp/mut/dur3.py > /tmp/mut/dur.py; python /tmp/mut/dur.py
