import re
s=open('.github/workflows/release.yml').read()
i=s.index("  attest:\n"); s=s[:i]  # nothing is signed (an attestation is public for good), released or published here
assert "id-token" not in s and "attestations" not in s
s=s.replace(s[s.index("name: Release"):s.index("permissions:\n  contents: read")],'name: Build check\n\non:\n  push:\n    branches: ["throwaway/build-check-0.10.0"]\n\n')
s=re.sub(r"concurrency:\n.*?\n\n","",s,count=1,flags=re.S)
s=s.replace("ref: refs/tags/${{ env.TAG }}","ref: ${{ github.sha }}")
s=s.replace("  TAG: ${{ inputs.tag || github.ref_name }}\n","")
a=s.index("      - id: version\n        run: |"); b=s.index("  linux:\n")
s=s[:a]+'      - id: version\n        run: echo "sha=$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"; echo "version=$(sed -n \'s/^version = "\\(.*\\)"/\\1/p\' Cargo.toml | head -1)" >> "$GITHUB_OUTPUT"\n\n'+s[b:]
s,n=re.subn(r'      - name: The tag still points[^\n]*\n        env:\n          SHA: [^\n]*\n        run: [^\n]*\n','',s); assert n and 'release_tag' not in s and '$TAG' not in s
open('.github/workflows/build-check.yml','w').write(s)
