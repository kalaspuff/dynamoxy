"""Removes one condition of the write path at a time in a copy of the checkout and runs the tests of writes: conds.py PART PARTS"""
import subprocess,sys,os,re,shutil
R="/home/agent/workspace"; part,parts=int(sys.argv[1]),int(sys.argv[2]); D=f"/tmp/w/condr{part}"
src=open(f"{R}/python/dynamoxy/repository.py").read()
M=[("control","",""),
("POSITIVE _holds_earlier always None","        written = item.get(WRITE_ID_ATTRIBUTE) if item is not None else None\n        if written is None","        written = None\n        if written is None"),
("_refuse_replaced: if lost","        if lost:\n            lost -=","        if True:\n            lost -="),
("_refuse_replaced: state.stored is not None","if edited is not None and state.stored is not None and not state.behind:","if edited is not None and not state.behind:"),
("_refuse_replaced: not state.behind","if edited is not None and state.stored is not None and not state.behind:","if edited is not None and state.stored is not None:"),
("_holds_earlier: written is None","if written is None or (write_seed is not None and written == new_write_id(write_seed)):","if (write_seed is not None and written == new_write_id(write_seed)):"),
("_holds_earlier: write_seed is not None","if written is None or (write_seed is not None and written == new_write_id(write_seed)):","if written is None or written == new_write_id(write_seed):"),
("_holds_earlier: instance is not None and _is_unseen","return written if instance is not None and found is not None and self._is_unseen(instance, found) else None","return written if found is not None else None"),
("_check_values: attribute in whole","doubtful |= {name for name in unsaved if schema.fields[name].attribute in whole}","doubtful |= set(unsaved)"),
("_keep_pending: write.call is not None","if write.call is not None and not write.call[0]:\n                        return","if not write.call[0]:\n                        return"),
("_keep_pending: _answered after a hook's error","                write.repository._answered(state, write)\n",""),
("_as_assigned: is_stored_in the item taken","                if self._is_stored_in(item, name, kept[name]):\n                    del assigned[name]\n                else:\n                    assigned[name]","                if False:\n                    del assigned[name]\n                else:\n                    assigned[name]"),
("_refuse_forgetting: not write.late","pending = [write for write in state.pending or () if not write.late]\n        if write_seed","pending = [write for write in state.pending or ()]\n        if write_seed"),
("_check_default: value is None","        value = operand.default.value\n        if value is None:\n            return\n","        value = operand.default.value\n"),
("_end_changes: if unsaved","            if unsaved:\n                self.schema.give(","            if True:\n                self.schema.give("),
("_kept: the shorter way for most updates","            last is not None\n            and not state.pending\n            and not state.loose","            False\n            and not state.pending\n            and not state.loose"),
("_assign_written: decoding straight into the instance","if load_into is not None and not self.client.hooks.has(\"after_load\", self.model_class):","if False:"),
("_later: if later and pending","if later and (state.pending or state.loose):","if True:"),
]
shutil.rmtree(D,ignore_errors=True); os.makedirs(D); subprocess.run(f"cd {R}; git archive HEAD | tar x -C {D}; cp python/dynamoxy/_core*.so {D}/python/dynamoxy/",shell=True,check=True)
T="tests/integration/test_every_order.py tests/integration/test_shared_instances.py tests/integration/test_hooks_of_repeated_writes.py tests/integration/test_unsaved_changes.py tests/integration/test_retried_writes.py tests/integration/test_what_counts_as_a_change.py tests/integration/test_patch*.py tests/integration/test_transaction*.py tests/integration/test_batch_writer.py tests/integration/test_rewrite.py tests/integration/test_call*.py tests/integration/test_updates*.py tests/integration/test_*token*.py tests/integration/test_*default*.py tests/integration/test_*invariants.py tests/integration/test_every_sequence.py"
import glob; T=" ".join(f[len(D)+1:] for t in T.split() for f in sorted(glob.glob(f"{D}/{t}")))
done=set(T.split()); T=" ".join(["tests/unit"]+[f[len(D)+1:] for f in sorted(glob.glob(f"{D}/tests/integration/test_*.py")) if f[len(D)+1:] not in done and "examples" not in f])
for i,(n,a,b) in enumerate(M):
    if i%parts!=part: continue
    if a and src.count(a)!=1: print("NOT FOUND",src.count(a),n,flush=True); continue
    open(f"{D}/python/dynamoxy/repository.py","w").write(src.replace(a,b) if a else src)
    r=subprocess.run(f"cd {D}; PYTHONPATH={D}/python:{D} python -c 'import dynamoxy;assert dynamoxy.__file__.startswith(\"{D}\")' && PYTHONPATH={D}/python:{D} pytest -q --maxfail=3 -n2 --dist worksteal -p no:cacheprovider {T} 2>&1 | grep -E '^FAILED|^ERROR|passed|failed' | cut -c1-170 | tail -2",shell=True,capture_output=True,text=True)
    print(n,"=>",r.stdout.strip().replace("\n"," | ") or r.stderr[-200:],flush=True)
