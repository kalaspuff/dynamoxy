"""Mutants of a module: gen(source) -> list of (id, line, kind, function, mutated ast thunk, desc)."""
import ast, copy

SWAP = {ast.Lt: ast.LtE, ast.LtE: ast.Lt, ast.Gt: ast.GtE, ast.GtE: ast.Gt, ast.Eq: ast.NotEq, ast.NotEq: ast.Eq,
        ast.Is: ast.IsNot, ast.IsNot: ast.Is, ast.In: ast.NotIn, ast.NotIn: ast.In}
ARITH = {ast.Add: ast.Sub, ast.Sub: ast.Add, ast.Mult: ast.FloorDiv, ast.FloorDiv: ast.Mult, ast.Div: ast.Mult,
         ast.Mod: ast.Mult, ast.LShift: ast.RShift, ast.BitOr: ast.BitAnd, ast.BitAnd: ast.BitOr}

class Site:
    def __init__(s, path, kind, desc, line, hdr, func): s.path, s.kind, s.desc, s.line, s.hdr, s.func = path, kind, desc, line, hdr, func

def header(st):
    end = st.end_lineno
    for f in ("body",):
        b = getattr(st, f, None)
        if isinstance(b, list) and b and isinstance(b[0], ast.stmt):
            end = max(st.lineno, b[0].lineno - 1)
    return (st.lineno, end)

def sites(tree):
    out = []
    def add(edit, kind, node, st, func, desc=""):
        h = header(st) if st else (node.lineno, node.lineno)
        out.append((edit, kind, getattr(node, "lineno", h[0]), h, func, desc))
    def exprs(node, st, func, setter, test=False, quiet=False):
        """node: expression; setter(new) puts a replacement in its place and returns an undo."""
        U = lambda n: ast.unparse(n)[:110]
        if isinstance(node, ast.BoolOp):
            def sw(n=node):
                o = n.op; n.op = ast.Or() if isinstance(o, ast.And) else ast.And(); return lambda: setattr(n, "op", o)
            add(sw, "and/or", node, st, func, U(node))
            for i, v in enumerate(node.values):
                def dr(n=node, i=i):
                    vs = n.values
                    if len(vs) == 2: return setter(vs[1 - i])
                    n.values = vs[:i] + vs[i+1:]; return lambda: setattr(n, "values", vs)
                add(dr, "drop-operand", v, st, func, U(v))
        if isinstance(node, ast.Compare):
            for i, op in enumerate(node.ops):
                if test and len(node.ops) == 1 and not isinstance(op, (ast.Lt, ast.LtE, ast.Gt, ast.GtE)): continue
                def sw(n=node, i=i):
                    o = n.ops; n.ops = o[:i] + [SWAP[type(o[i])]()] + o[i+1:]; return lambda: setattr(n, "ops", o)
                add(sw, "boundary" if isinstance(op, (ast.Lt, ast.LtE, ast.Gt, ast.GtE)) else "cmp", node, st, func, U(node))
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not) and not test:
            add(lambda n=node: setter(n.operand), "un-not", node, st, func, U(node))
        if isinstance(node, ast.BinOp) and type(node.op) in ARITH and not quiet and not isinstance(node.left, (ast.JoinedStr,)):
            def sw(n=node):
                o = n.op; n.op = ARITH[type(o)](); return lambda: setattr(n, "op", o)
            add(sw, "arith", node, st, func, U(node))
        if isinstance(node, ast.Constant) and not quiet:
            v = node.value
            if v is True or v is False:
                add(lambda n=node: setter(ast.copy_location(ast.Constant(not n.value), n)), "bool", node, st, func, str(v))
            elif type(v) in (int, float):
                add(lambda n=node: setter(ast.copy_location(ast.Constant(n.value + 1), n)), "num+1", node, st, func, str(v))
        if isinstance(node, ast.IfExp):
            for b in (True, False):
                def c(n=node, b=b):
                    o = n.test; n.test = ast.copy_location(ast.Constant(b), o); return lambda: setattr(n, "test", o)
                add(c, f"ifexp={b}", node.test, st, func, U(node.test))
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            for g in node.generators:
                for i, t in enumerate(g.ifs):
                    def c(g=g, i=i):
                        o = g.ifs; g.ifs = o[:i] + o[i+1:]; return lambda: setattr(g, "ifs", o)
                    add(c, "drop-compif", t, st, func, U(t))
        if isinstance(node, ast.Call) and not quiet:
            for i, k in enumerate(node.keywords):
                if k.arg is None: continue
                def c(n=node, i=i):
                    o = n.keywords; n.keywords = o[:i] + o[i+1:]; return lambda: setattr(n, "keywords", o)
                if U(node.func) not in ("cast", "TypeVar"):
                    add(c, "drop-kw", k.value, st, func, f"{U(node.func)[:50]}({k.arg}={U(k.value)[:50]})")
        # children
        name = ast.unparse(node.func) if isinstance(node, ast.Call) else ""
        q = quiet or isinstance(node, ast.JoinedStr) or name.endswith("Error") or name.endswith("_error")
        if isinstance(node, ast.Call) and name == "cast":
            q = True
        for f, v in ast.iter_fields(node):
            if isinstance(v, ast.expr):
                def s(new, n=node, f=f):
                    o = getattr(n, f); setattr(n, f, new); return lambda: setattr(n, f, o)
                sub_test = isinstance(node, ast.IfExp) and f == "test"
                if isinstance(node, ast.Lambda) and f == "body": pass
                exprs(v, st, func, s, sub_test, q)
            elif isinstance(v, list):
                for i, e in enumerate(v):
                    if isinstance(e, ast.expr):
                        def s(new, l=v, i=i):
                            o = l[i]; l[i] = new
                            return lambda: l.__setitem__(i, o)
                        exprs(e, st, func, s, False, q)
                    elif isinstance(e, ast.keyword):
                        def s(new, k=e):
                            o = k.value; k.value = new; return lambda: setattr(k, "value", o)
                        exprs(e.value, st, func, s, False, q)
                    elif isinstance(e, ast.comprehension):
                        def s(new, k=e):
                            o = k.iter; k.iter = new; return lambda: setattr(k, "iter", o)
                        exprs(e.iter, st, func, s, False, q)
                        for j, t in enumerate(e.ifs):
                            def s(new, l=e.ifs, j=j):
                                o = l[j]; l[j] = new; return lambda: l.__setitem__(j, o)
                            exprs(t, st, func, s, True, q)
    def rep(lst, i, new):
        o = lst[i]; lst[i] = ast.copy_location(new, o); return lambda: lst.__setitem__(i, o)
    def block(stmts, func):
        for i, st in enumerate(stmts):
            U = ast.unparse(st).split("\n")[0][:120]
            drop = lambda l=stmts, i=i: rep(l, i, ast.Pass())
            if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if any("overload" in ast.unparse(d) for d in st.decorator_list): continue
                fn = f"{func}.{st.name}".lstrip(".")
                for name, vals in (("defaults", st.args.defaults), ("kw", st.args.kw_defaults)):
                    for j, d in enumerate(vals):
                        if d is not None and isinstance(d, ast.Constant) and d.value is not None and not isinstance(d.value, str):
                            nv = (not d.value) if isinstance(d.value, bool) else (d.value + 1 if type(d.value) in (int, float) else None)
                            if nv is None: continue
                            def c(l=vals, j=j, nv=nv): return rep(l, j, ast.Constant(nv))
                            out.append((c, "default", d.lineno, (st.body[0].lineno, st.end_lineno), fn, f"default {ast.unparse(d)} -> {nv} in {fn}"))
                block(st.body, fn); continue
            if isinstance(st, ast.ClassDef):
                block(st.body, f"{func}.{st.name}".lstrip(".")); continue
            if isinstance(st, ast.If):
                if "TYPE_CHECKING" in ast.unparse(st.test): 
                    block(st.orelse, func); continue
                for b in (True, False):
                    def c(n=st, b=b):
                        o = n.test; n.test = ast.copy_location(ast.Constant(b), o); return lambda: setattr(n, "test", o)
                    add(c, f"if={b}", st, st, func, ast.unparse(st.test)[:120])
            if isinstance(st, ast.While) and not isinstance(st.test, ast.Constant):
                def c(n=st):
                    o = n.test; n.test = ast.copy_location(ast.Constant(False), o); return lambda: setattr(n, "test", o)
                add(c, "while=False", st, st, func, ast.unparse(st.test)[:120])
            if isinstance(st, ast.Raise): add(drop, "drop-raise", st, st, func, U)
            if isinstance(st, ast.Return):
                if st.value is None: add(drop, "drop-return", st, st, func, U)
                elif not isinstance(st.value, ast.Constant) or st.value.value is not None:
                    if not (isinstance(st.value, ast.Constant) and isinstance(st.value.value, bool)):
                        add(lambda l=stmts, i=i: rep(l, i, ast.Return(ast.copy_location(ast.Constant(None), l[i]))), "return-None", st, st, func, U)
                    if i == len(stmts) - 1 and func_end.get(id(st)) is None: add(drop, "drop-return", st, st, func, U)
                else: add(drop, "drop-return", st, st, func, U)
            if isinstance(st, ast.Expr) and not isinstance(st.value, (ast.Constant, ast.Yield, ast.YieldFrom)): add(drop, "drop-call", st, st, func, U)
            if isinstance(st, ast.Expr) and isinstance(st.value, ast.Constant): continue
            if isinstance(st, ast.AugAssign): add(drop, "drop-aug", st, st, func, U)
            if isinstance(st, ast.Assign) and func and any(isinstance(t, (ast.Attribute, ast.Subscript)) for t in st.targets):
                add(drop, "drop-set", st, st, func, U)
            if isinstance(st, ast.Assign) and any(ast.unparse(t) in ("__all__", "__slots__") for t in st.targets): continue
            if isinstance(st, ast.AnnAssign) and st.value is not None and isinstance(st.target, (ast.Attribute,)): add(drop, "drop-set", st, st, func, U)
            if isinstance(st, ast.Delete): add(drop, "drop-del", st, st, func, U)
            if isinstance(st, (ast.Break, ast.Continue)):
                add(drop, "drop-jump", st, st, func, U)
                add(lambda l=stmts, i=i, s=st: rep(l, i, ast.Continue() if isinstance(s, ast.Break) else ast.Break()), "swap-jump", st, st, func, U)
            # expressions of the statement itself
            quiet = isinstance(st, ast.Raise) or U.startswith("raise ")
            for f, v in ast.iter_fields(st):
                if f in ("annotation", "returns", "decorator_list", "target", "targets", "type_params"): continue
                if isinstance(v, ast.expr):
                    def s(new, n=st, f=f):
                        o = getattr(n, f); setattr(n, f, new); return lambda: setattr(n, f, o)
                    exprs(v, st, func, s, f == "test", quiet)
            if isinstance(st, (ast.With, ast.AsyncWith)):
                for it in st.items:
                    def s(new, n=it):
                        o = n.context_expr; n.context_expr = new; return lambda: setattr(n, "context_expr", o)
                    exprs(it.context_expr, st, func, s, False, quiet)
                if "suppress" in U: add(lambda n=st, l=stmts, i=i: rep(l, i, ast.If(ast.copy_location(ast.Constant(True), n), n.body, [])), "drop-suppress", st, st, func, U)
            if isinstance(st, ast.Try):
                for h in st.handlers:
                    t = h.type
                    cands = []
                    if isinstance(t, ast.Tuple):
                        for j in range(len(t.elts)):
                            cands.append((ast.Tuple(t.elts[:j] + t.elts[j+1:], ast.Load()), ast.unparse(t.elts[j])))
                    elif t is not None: cands.append((ast.Tuple([], ast.Load()), ast.unparse(t)))
                    for new, d in cands:
                        def c(h=h, new=new):
                            o = h.type; h.type = ast.copy_location(new, o); return lambda: setattr(h, "type", o)
                        out.append((c, "drop-except", h.lineno, (h.lineno, h.body[0].end_lineno), func, f"except {d}"))
                    block(h.body, func)
                if st.finalbody: 
                    def c(n=st):
                        o = n.finalbody; n.finalbody = [ast.copy_location(ast.Pass(), o[0])]; return lambda: setattr(n, "finalbody", o)
                    out.append((c, "drop-finally", st.finalbody[0].lineno, header(st.finalbody[0]), func, ast.unparse(st.finalbody[0])[:100]))
            if isinstance(st, ast.Match):
                for k in st.cases: block(k.body, func)
            for f in ("body", "orelse", "finalbody"):
                b = getattr(st, f, None)
                if isinstance(b, list) and b and isinstance(b[0], ast.stmt): block(b, func)
    func_end = {}
    for n in ast.walk(tree):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)): func_end[id(n.body[-1])] = 1
    block(tree.body, "")
    return out

if __name__ == "__main__":
    import sys, collections
    for p in sys.argv[1:]:
        t = ast.parse(open(p).read()); ss = sites(t); ref = ast.dump(t); bad = 0
        for s in ss:
            u = s[0]()
            try: compile(ast.fix_missing_locations(t), p, "exec")
            except SyntaxError as e: bad += 1
            u()
        assert ast.dump(t) == ref
        print(p.split("/")[-1], len(ss), "bad", bad, dict(collections.Counter(s[1] for s in ss)))
