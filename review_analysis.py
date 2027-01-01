"""Additional analyses for the supervisor's review (points 16, 18, 23). No new measurements, no API calls.

Run in the thesis folder:  python review_analysis.py
Reads : results_enum_sf1.csv, results_enum_sf1_median.csv, timings_remeasure2_sf1.csv, timings_remeasure2_sf5.csv,
        llm_cache_<model>.json (if present)
Writes: review_search.csv, review_rules.csv, review_paired.csv
"""
import csv, os, random, statistics as st
from collections import defaultdict
import prototype2 as P

BUDGET, N_RANDOM, RESTART_REPEATS = 25, 10000, 20


def load(path):
    out = {}
    for r in csv.DictReader(open(path, encoding="utf-8")):
        if not r["id"].startswith("S"):
            continue
        cfg = tuple(int(r[x]) for x in P.RULE_IDS)
        out[cfg] = {"id": r["id"], "cfg": cfg, "K1_ms": float(r["K1_ms"]), "K2_MB": float(r["K2_MB"]),
                    "K3_joins": int(r["K3_joins"]), "K4": int(float(r["K4"])),
                    "admissible": r["valid"] == "True" and r["grain_ok"] == "True" and float(r["info_preserved"]) >= 0.999}
    return out


def greedy(by, rng, start):
    """Steepest descent on K1 only; restarts from a random new candidate until the budget is used."""
    seen, cur = [start], start
    while len(seen) < BUDGET:
        nb = list(P.neighbours(cur)); rng.shuffle(nb)
        for n in nb:
            if n not in seen and len(seen) < BUDGET:
                seen.append(n)
        best = min([n for n in nb if n in seen] + [cur], key=lambda c: by[c]["K1_ms"])
        if best != cur:
            cur = best
        elif len(seen) < BUDGET:
            cur = rng.choice([c for c in by if c not in seen]); seen.append(cur)
    return seen


def score(by, evaluated, s3, s4, fastest):
    ok = [by[c] for c in evaluated if by[c]["admissible"]]
    f3 = {r["id"] for r in P.pareto(ok, False)}; f4 = {r["id"] for r in P.pareto(ok, True)}
    best = min(ok, key=lambda r: r["K1_ms"])
    return len(f3 & s3) / len(s3), len(f4 & s4) / len(s4), best["K1_ms"], best["id"] == fastest


def row(name, res):
    m = [st.mean(x) for x in zip(*res)]
    print(f"   {name:36s} K1-K3 front {m[0]:.3f}   K1-K4 front {m[1]:.3f}   best K1 {m[2]:6.1f} ms   fastest found {100 * m[3]:5.1f} %")
    return {"strategy": name, "cover_K1K3": round(m[0], 3), "cover_K1K4": round(m[1], 3),
            "mean_best_K1_ms": round(m[2], 1), "fastest_found_pct": round(100 * m[3], 1), "runs": len(res)}


def searches(by, label, out):
    adm = [r for r in by.values() if r["admissible"]]
    s3 = {r["id"] for r in P.pareto(adm, False)}; s4 = {r["id"] for r in P.pareto(adm, True)}
    fastest = min(adm, key=lambda r: r["K1_ms"])["id"]
    print(f"\n=== {label}: front K1-K3 = {len(s3)}, front K1-K4 = {len(s4)}, fastest {fastest}")
    print(f"   added by K4: {' '.join(sorted(s4 - s3)) or '-'}   removed by K4: {' '.join(sorted(s3 - s4)) or '-'}")
    res = []
    same = 0
    ev = {u: {c: P.simulate_search(by, u, BUDGET, c)[0] for c in by} for u in (False, True)}
    same = sum(set(ev[False][c]) == set(ev[True][c]) for c in by)
    for u in (False, True):
        name = "Pareto search " + ("K1-K4" if u else "K1-K3")
        # coverage of the front that the search itself reports (as in Table 5.5)
        rr = []
        for c in by:
            ok = [by[x] for x in ev[u][c] if by[x]["admissible"]]
            f = {r["id"] for r in P.pareto(ok, u)}; b = min(ok, key=lambda r: r["K1_ms"])
            rr.append((len(f & s3) / len(s3), len(f & s4) / len(s4), b["K1_ms"], b["id"] == fastest))
        res.append(row(name + " (own front, Table 5.5)", rr))
        res.append(row(name, [score(by, ev[u][c], s3, s4, fastest) for c in by]))
    print(f"   identical set of evaluated candidates with and without K4: {same} of {len(by)} starts")
    d = [len(P.pareto([by[x] for x in ev[True][c] if by[x]['admissible']], True)) -
         len(P.pareto([by[x] for x in ev[False][c] if by[x]['admissible']], False)) for c in by]
    print(f"   mean size of the reported front, K1-K4 minus K1-K3: {st.mean(d):+.2f}")
    rng = random.Random(42); keys = list(by)
    res.append(row("Greedy search on K1", [score(by, greedy(by, rng, c), s3, s4, fastest)
                                           for c in by for _ in range(RESTART_REPEATS)]))
    res.append(row("Random search", [score(by, rng.sample(keys, BUDGET), s3, s4, fastest) for _ in range(N_RANDOM)]))
    for r in res: out.append({"data": label, "front_K1K3": len(s3), "front_K1K4": len(s4), **r})


def rules(by, label, out):
    print(f"\n=== Rule effects on K1, {label}")
    for i, rid in enumerate(P.RULE_IDS):
        pr = [(by[c], by[c[:i] + (1,) + c[i + 1:]]) for c in by if c[i] == 0 and c[:i] + (1,) + c[i + 1:] in by]
        e = [(b["K1_ms"] - a["K1_ms"]) / a["K1_ms"] * 100 for a, b in pr]
        print(f"   {rid}: pairs {len(pr):>2}   mean {st.mean(e):+6.1f} %   median {st.median(e):+6.1f} %")
        out.append({"data": label, "rule": rid, "pairs": len(pr), "mean_pct": round(st.mean(e), 1), "median_pct": round(st.median(e), 1)})


def paired(sf, out):
    path = f"timings_remeasure2_sf{sf}.csv"
    if not os.path.exists(path):
        print(f"\n{path} not found - skipped"); return
    q = defaultdict(list)
    for r in csv.DictReader(open(path, encoding="utf-8")):
        q[(r["schema"], int(r["cycle"]), r["query"])].append(float(r["ms"]))
    tot = defaultdict(lambda: defaultdict(float))
    for (s, c, _), v in q.items(): tot[s][c] += st.median(v)
    cyc = sorted(next(iter(tot.values())))
    print(f"\n=== Paired differences within the same cycle, SF {sf} ({len(cyc)} cycles), 95 % CI")
    t = P.t975(len(cyc) - 1)
    pairs = [("S1011101", x) for x in ("original", "star", "heuristic", "star_full", "S1111111", "S1111101", "S1110101", "S1010101", "S1001001")]
    pairs += [("S1111101", "star_full")] + [(x, "star") for x in ("S1110101", "S1010101", "S1001001")] + [("heuristic", "original")]
    for a, b in pairs:
        if a not in tot or b not in tot: continue
        d = [tot[a][c] - tot[b][c] for c in cyc]; m = st.mean(d); h = t * st.stdev(d) / len(d) ** 0.5
        mb = st.mean(tot[b][c] for c in cyc); sig = m - h > 0 or m + h < 0
        print(f"   {a:9s} - {b:9s} {m:+8.1f} ms  [{m - h:+8.1f}, {m + h:+8.1f}]  ({100 * m / mb:+5.1f} %)  {'reliable' if sig else 'not reliable'}")
        out.append({"SF": sf, "a": a, "b": b, "diff_ms": round(m, 1), "ci_low": round(m - h, 1), "ci_high": round(m + h, 1),
                    "diff_pct": round(100 * m / mb, 1), "ci_excludes_zero": sig})


if __name__ == "__main__":
    s, r, p = [], [], []
    single, med = load("results_enum_sf1.csv"), load("results_enum_sf1_median.csv")
    searches(single, "E1 single pass, Haiku 4.5", s)
    searches(med, "Medians of 3 passes, Haiku 4.5", s)
    for m in ("claude-opus-5-5", "claude-fable-5-2"):
        c = P.load_json(f"llm_cache_{m}.json", {})
        if all(x["id"] in c for x in med.values()):
            searches({k: dict(v, K4=c[v["id"]]["overall"]) for k, v in med.items()}, f"Medians of 3 passes, {m}", s)
    rules(single, "E1 single pass", r); rules(med, "medians of 3 passes", r)
    paired(1, p); paired(5, p)
    P.write_csv("review_search.csv", s); P.write_csv("review_rules.csv", r)
    if p: P.write_csv("review_paired.csv", p)
    print("\nSaved review_search.csv, review_rules.csv" + (", review_paired.csv" if p else ""))
