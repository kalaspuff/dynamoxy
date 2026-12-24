"""Does a condition that no test notices matter? Runs this harness on the changed copy: python survivors.py BRANCH_DIR WORK_DIR NUMBER..."""
import os, pathlib, re, shutil, subprocess, sys
here = pathlib.Path(__file__).resolve().parent
text = (here / "mutants.py").read_text()
M = eval(text[text.index("M = [") + 4:text.index("\n]\n") + 2])
source, work = map(pathlib.Path, sys.argv[1:3])
def run(copy):
    out = []
    for args in (["shared.py", "300000", "3000", "--versioned", "yes"], ["shared.py", "400000", "3000", "--versioned", "no"], ["sequences.py", "500000", "5000", "--show", "0"]):
        p = subprocess.run([sys.executable, str(here.parent / args[0]), *args[1:]], env={**os.environ, "PYTHONPATH": f"{copy}/python"}, cwd=work, capture_output=True, text=True)
        found = re.search(r"rounds \d+ findings (\d+)", p.stdout)
        tail = p.stdout[found.end():] if found else p.stderr[-300:]
        out.append((int(found[1]) if found else -1, " / ".join(l.strip() for l in tail.splitlines()[1:4])[:230]))
    return out
for n in sys.argv[3:]:
    if n == "base": name, copy = "the branch", source
    else:
        name, file, old, new = M[int(n)]
        copy = work / f"s{n}"; shutil.rmtree(copy, ignore_errors=True)
        shutil.copytree(source / "python", copy / "python", ignore=shutil.ignore_patterns("__pycache__"))
        path = copy / "python/dynamoxy" / file; t = path.read_text(); assert t.count(old) == 1; path.write_text(t.replace(old, new))
    for what, (count, kinds) in zip(("shared, version", "shared, none", "one task"), run(copy)): print(f"{n:>4} {name[:52]:52} {what:16} {count:4} {kinds}", flush=True)
