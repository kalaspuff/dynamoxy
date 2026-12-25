cd /home/agent/workspace; mkdir -p /tmp/mut/repo5 /tmp/mut/res5
rsync -a --delete --exclude .git --exclude .venv --exclude target --exclude node_modules --exclude .coverage ./ /tmp/mut/repo5/
