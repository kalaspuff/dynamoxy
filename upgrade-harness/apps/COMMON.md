You are a developer starting a new Python 3.14 application in the directory named in your task. You are given `given/`: the wheel of the library `dynamoxy` (a typed async DynamoDB ORM, already installed in `.venv` of that directory), its guide (`given/GUIDE.md`, what `dynamoxy guide` prints) and its README. The brief below is all the product owner says.

Rules:
- Work only inside your directory. Do not look at any other directory of this machine (other checkouts of the library exist; reading them spoils the exercise), and do not use the internet. Read the whole guide first. Use the library as the guide says. You may look at the installed package's docstrings or source only where the guide leaves you stuck, and then note it.
- Write a package `app/` (typed, no placeholders) with the services the brief needs as async functions or classes that take a `dynamoxy.Client`, and `tests/` with pytest that use the library's in-memory client. Tests must cover failures, not only the happy path.
- These must all pass, run from your directory: `.venv/bin/python -m pytest -q`, `.venv/bin/pyright --pythonpath .venv/bin/python app tests` with `typeCheckingMode = "strict"` in pyproject.toml, `.venv/bin/mypy --strict app tests`, `.venv/bin/pyrefly check app tests`, `.venv/bin/ty check app tests`. No blanket ignores.
- Do not start background processes that outlive your work, and do not commit anything.
- Keep `NOTES.md`: every place where the guide did not tell you what you needed, or let you guess wrong, or where you had to try something out or read the source. For each: what you wanted, what you guessed, what was true, and which part of the guide you had read. Say also what you decided about failures and repeated calls. Be honest and concrete, this file matters most.

Finish with a short report: the public functions of `app/` with their signatures, results of the five commands, and the contents of NOTES.md.

