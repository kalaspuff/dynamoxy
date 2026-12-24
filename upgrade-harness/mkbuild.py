import re
s=open('.github/workflows/release.yml').read()
i=s.index("  github-release:\n"); s=s[:i]
s=s.replace(s[s.index("name: Release"):s.index("permissions:\n  contents: read")],'name: Build check\n\non:\n  push:\n    branches: ["throwaway/build-check-0.10.0"]\n\n')
s=re.sub(r"concurrency:\n.*?\n\n","",s,count=1,flags=re.S)
s=s.replace("ref: refs/tags/${{ env.TAG }}","ref: ${{ github.sha }}")
s=s.replace("  TAG: ${{ inputs.tag || github.ref_name }}\n","")
a=s.index("      - id: version\n        run: |"); b=s.index("  linux:\n")
s=s[:a]+'      - id: version\n        run: echo "sha=$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"\n\n'+s[b:]
open('.github/workflows/build-check.yml','w').write(s)
