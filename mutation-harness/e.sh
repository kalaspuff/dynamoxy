cd /home/agent/workspace; export PATH=/home/agent/workspace/.venv/bin:$PATH; set -o pipefail
lint(){ ruff check -q --fix tests python; ruff format -q tests python; ruff check --output-format concise tests python|tail -20; }
