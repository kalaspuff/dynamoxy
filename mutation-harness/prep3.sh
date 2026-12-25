# repo3: the library as the run mutated it, with the tests as they are now
rm -rf /tmp/mut/repo3; cp -r /tmp/mut/repo /tmp/mut/repo3; rm -f /tmp/mut/repo3/.coverage
rm -rf /tmp/mut/repo3/tests; cp -r /home/agent/workspace/tests /tmp/mut/repo3/tests
cd /tmp/mut/repo3; export PATH=/home/agent/workspace/.venv/bin:$PATH PYTHONPATH=/tmp/mut/repo3:/tmp/mut/repo3/python
COVERAGE_CORE=ctrace timeout 1500 pytest -q -n 4 -p no:cacheprovider --cov=dynamoxy --cov-branch --cov-context=test --cov-report= --junitxml=/tmp/mut/j3.xml > /tmp/mut/cov3.log 2>&1
tail -30 /tmp/mut/cov3.log
