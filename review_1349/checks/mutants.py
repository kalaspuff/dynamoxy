"""Changes single conditions of the branch's new code, one per copy, and runs the tests that belong to it.

    python mutants.py BRANCH_DIR WORK_DIR [part/of]

BRANCH_DIR is `git archive` of the branch with _core.abi3.so in python/dynamoxy. A mutant that no test notices is printed as SURVIVED."""
import os, pathlib, shutil, subprocess, sys, time

M = [  # (name, file, old, new)
 ("view: updates look for no unseen put", "repository.py", "return bool(basis.settled) or (basis.base is None and self._later_than_put(instance, basis))", "return False"),
 ("view: only puts of settled writes are unseen", "repository.py", "return bool(basis.settled) or (basis.base is None and self._later_than_put(instance, basis))", "return bool(basis.settled)"),
 ("settled bases are forgotten", "repository.py", "        basis.settled = settled\n        return basis\n", "        return basis\n"),
 ("after(): attempts of one token bring no settled writes", "repository.py", "        return self if len(settled) == len(self.settled) else self.on(tuple(settled))", "        return self"),
 ("keep(): values stay references", "repository.py", "            self.values = {name: _copied(value) for name, value in self.values.items()}", "            pass"),
 ("_kept: values of another item count as changes", "repository.py", "            if one.base is not state.last:  # what another item gave it since is no change\n                later &= unsaved\n", ""),
 ("_kept: address has changes", "repository.py", "        if address and state.last is None and all(", "        if False and all("),
 ("_kept: what is stored is not taken off", "repository.py", "        kept -= stored\n", ""),
 ("_kept: assigned again after the call is lost", "repository.py", "            kept |= later\n", ""),
 ("_take: changes on top of an item that does not follow", "repository.py", "                behind = any(not _same_stored(now, item, attribute) for attribute in changed)", "                behind = False"),
 ("_take: projection compares all fields", "repository.py", "                    changed &= state.read  # nothing is known of the others, which no answer can contradict", "                    pass"),
 ("_take: fell behind since the call is ignored", "repository.py", "            if state.behind and state.fell is not basis.fell:\n                # It fell", "            if False:\n                # It fell"),
 ("_take: order of two answers is not doubted", "repository.py", "                if state.behind or (changed and (None in stores or not changed.isdisjoint(mine))):", "                if False:"),
 ("_take: other answers' values are dropped", "repository.py", "                if changed:\n                    others =", "                if False:\n                    others ="),
 ("_apply: a versioned put keeps an overtaken instance unbehind", "repository.py", "                    self._fall_behind(instance)\n                return  # else it was read since", "                    pass\n                return  # else it was read since"),
 ("_apply: given values count as changes", "repository.py", "            if given:\n                schema.give(instance, given)\n", ""),
 ("_apply: any put ends behind", "repository.py", "            if basis is None or (not overtaken and state.fell is basis.fell):", "            if True:"),
 ("_check_follows: never refuses", "repository.py", "        if held is None or (held not in its_own and held != item.get(version.attribute)):", "        if False:"),
 ("_check_values: another task's answer since the call", "repository.py", "        if state.reads is not called.reads:\n", "        if False:\n"),
 ("_check_values: versioned address may replace", "repository.py", "            if version is not None and schema.unsaved(instance, item) & kept.keys():", "            if False:"),
 ("_check_values: a part of a value that an address holds", "repository.py", "            doubtful = {name for name in unsaved - kept.keys() if not whole.get(schema.fields[name].attribute, True)}", "            doubtful = set()"),
 ("_check_values: item deleted since", "repository.py", "            if basis.base is not None:  # the instance was given values since, and its item was deleted", "            if False:"),
 ("_check_values: two cut updates in unknown order", "repository.py", "        if version is None or not basis.checked:\n            attempts", "        if False:\n            attempts"),
 ("_refuse_mixed: same change is refused", "repository.py", "                unsaved &= schema.unsaved(source, self._evaluate(stored, actions), only=parts)", "                pass"),
 ("_refuse_mixed: no read for a pending write", "repository.py", "        if owner is not None and owner.pending:\n            key = self._write_key(instance)", "        if False:\n            key = self._write_key(instance)"),
 ("_end_pending: no update may be late", "repository.py", "            one.late = True\n", "            continue\n"),
 ("_end_pending: late although the item has it", "repository.py", "            if deleted or not one.may_be_late(item) or (item or {}).get(WRITE_ID_ATTRIBUTE) == one.write_id:", "            if deleted or not one.may_be_late(item):"),
 ("may_be_late: patches too", "repository.py", "            return self.patch is None  # else it is refused when anything changed", "            return True"),
 ("may_be_late: versioned never", "repository.py", "        return item is not None and _same_version(item.get(version.attribute), self.expected)", "        return False"),
 ("_answered: found writes stay pending", "repository.py", "        _drop_pending(state, [write, *write.found])", "        _drop_pending(state, [write])"),
 ("_answered: ends writes it did not know", "repository.py", "        _end_pending(state, write.known or (), item, deleted", "        _end_pending(state, state.pending or (), item, deleted"),
 ("_keep_pending: a repeat takes its own values", "repository.py", "                basis.values = first.values  # what was assigned since the first attempt with its token is a change", "                basis.keep()"),
 ("_basis_of_same: parts are taken as stored", "repository.py", "for name, value in (basis.values or {}).items() if stores[fields[name].attribute]}", "for name, value in (basis.values or {}).items()}"),
 ("_basis_of_same: checked is the call's", "repository.py", "            basis.checked = earlier.basis.checked\n", "            pass\n"),
 ("_patched_basis: a hook's changes are the application's", "repository.py", "            basis.stores = {**dict.fromkeys(changed, True), **(basis.stores or {})}", "            pass"),
 ("_is_stored_by: conditions are not compared", "repository.py", "        if write.mode != \"create\" and not self._same_update(earlier.call, ((), condition, False)):", "        if False:"),
 ("_later_than_put: values of a view", "repository.py", "        return any(then is None or name not in then or _differs(get(name), then[name]) for name in later)", "        return bool(later)"),
 ("_run_after: what hooks assign is a change", "repository.py", "            if made:\n                self.schema.give(instance, made)", "            if False:\n                self.schema.give(instance, made)"),
 ("_refreshed: evaluated although behind", "repository.py", "(view is not None or state is None or not (state.partial or state.behind))", "True"),
 ("_settled_instance: another writer's item follows", "repository.py", "                write.basis.checked = False  # another writer's: what the instance held is not what it follows", "                pass"),
 ("tx: known writes of a token all end", "transactions.py", "                    known = [write for write in known if write.mode == \"delete\"]", "                    pass"),
 ("tx: a repeat's basis", "transactions.py", "                planned.basis = planned.basis.after(one for one in planned.known if one.is_same(planned))", "                pass"),
 ("unsaved: 1 and True are one", "schema.py", "(not untyped or repr(encoded) == repr(stored))", "True"),
 ("unsaved: given values are changes", "schema.py", "            if given and name in given and _is_same(value, given[name]):\n                continue\n", ""),
 ("unsaved: another form of the stored value is a change", "schema.py", "            if not _is_same(value, self._read(name, attribute, stored)):\n                unsaved.add(name)", "            unsaved.add(name)"),
 ("state: a copy forgets the last item", "schema.py", "        copied.forgotten, copied.read = self._left_out(), self.read", "        copied.read = self.read"),
 ("state: a deep copy forgets the last item", "schema.py", "            forgotten=copy.deepcopy(self._left_out(), memo),\n", ""),
 ("state: a pickle forgets the last item", "schema.py", "        given = self.given if self.stored is not None or last is None else (last, self.gave())", "        given = self.given"),
 ("editing: a hook's write is followed", "_editing.py", "        self.before = self.item = self.edit.item = item\n", "        pass\n"),
 ("batch: a put without a basis", "batch.py", "            repository._apply(instance, values, self.item, self.basis)", "            repository._apply(instance, values, self.item)"),
]
TESTS = """test_unsaved_changes test_every_sequence test_shared_instances test_retried_writes test_instances test_write_ids test_patch test_edits
test_unique_outcomes test_used_tokens test_batch_writer test_delete_many test_errors_after_writes test_transactions test_rewrite test_loading test_hostile_network
test_cancellation test_deadlines test_pydantic test_repository test_unique test_model_invariants test_single_table_invariants""".split()
source, work = map(pathlib.Path, sys.argv[1:3])
part, of = map(int, (sys.argv[3] if len(sys.argv) > 3 else "0/1").split("/"))
only = sys.argv[4] if len(sys.argv) > 4 else ""
for number, (name, file, old, new) in enumerate(M):
    if number % of != part or only not in name: continue
    copy = work / f"m{part}"
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(source, copy, ignore=shutil.ignore_patterns("__pycache__", "docs", "fuzz", "crates", ".git"))
    path = copy / "python/dynamoxy" / file
    text = path.read_text()
    if text.count(old) != 1:
        print(f"?? {name}: found {text.count(old)} times", flush=True); continue
    path.write_text(text.replace(old, new))
    env = {**os.environ, "PYTHONPATH": f"{copy}/python:{copy}", "PYTHONDONTWRITEBYTECODE": "1"}
    begin = time.time()
    tests = [f"tests/integration/{t}.py" for t in TESTS] + ["tests/unit/test_models.py"]
    check = subprocess.run([sys.executable, "-c", "import dynamoxy; print(dynamoxy.__file__)"], cwd=copy, env=env, capture_output=True, text=True).stdout.strip()
    assert check.startswith(str(copy)), check
    run = subprocess.run([sys.executable, "-m", "pytest", "-q", "-x", "-m", "not e2e", "-p", "no:cacheprovider", *tests], cwd=copy, env=env, capture_output=True, text=True)
    failed = [l for l in run.stdout.splitlines() if l.startswith(("FAILED", "ERROR"))]
    print(f"{'killed  ' if run.returncode == 1 else 'SURVIVED' if run.returncode == 0 else 'odd'} {number:2} {name}  ({time.time()-begin:.0f} s) {failed[0][:130] if failed else run.stdout.splitlines()[-1][:120]}", flush=True)
