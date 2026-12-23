#!/bin/bash
# waits until a pull request has no pending check, or one failed
cd /home/agent/workspace
while true; do o=$(gh pr checks "$1" 2>/dev/null | cut -f1,2); if [ -n "$o" ]; then echo "$o" | grep -qP '\tfail' && break; echo "$o" | grep -qP '\tpending' || break; fi; sleep 45; done
echo "$o" | grep -vP '\tpass'; echo "$o" | cut -f2 | sort | uniq -c
gh api repos/kalaspuff/dynamoxy/pulls/$1/comments --jq '.[]|"\(.id) \(.path):\(.line) \(.body[:1500])"'
