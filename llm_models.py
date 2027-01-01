"""Comparison of the semantic criterion K4 across several language models.

Uses the same prompt (prototype2.PROMPT) and the same stored schema descriptions as the
original runs with Claude Haiku 4.5, so only the model changes. Run in the thesis folder:

  python llm_models.py list                          models available for your API key
  python llm_models.py score    --model MODEL_ID     K4 for all 96 candidates + baselines (1 call each)
  python llm_models.py validate --model MODEL_ID     the 9 E5 schemas, basic + rich, 3 repeats each
  python llm_models.py compare  --model ID1 [--model ID2 ...]
                                                     compares the models with Haiku 4.5 and the experts

Results are cached per model (llm_cache_<model>.json, llm_validation_results_<model>.json),
so an interrupted run continues where it stopped and nothing is sent twice.
"""
import argparse, csv, glob, json, os, re, statistics, time
import prototype2 as P
import llm_validation as LV

HAIKU = "claude-haiku-4-5-20251001"


def safe(m): return re.sub(r"[^A-Za-z0-9._-]", "_", m)
def cache_path(m): return "llm_cache_v2.json" if m == HAIKU else f"llm_cache_{safe(m)}.json"
def val_path(m): return "llm_validation_results.json" if m == HAIKU else f"llm_validation_results_{safe(m)}.json"


def ask(model, text):
    import anthropic
    client = anthropic.Anthropic()
    for attempt in range(5):
        try:
            msg = client.messages.create(model=model, max_tokens=2000,
                                         messages=[{"role": "user", "content": P.PROMPT + text}])
            body = "".join(b.text for b in msg.content if getattr(b, "type", "") == "text")
            return json.loads(re.search(r"\{.*\}", body, re.S).group(0))
        except Exception as e:                      # rate limit, overload or unparsable answer
            print(f"   retry {attempt + 1}: {type(e).__name__}: {str(e)[:120]}")
            time.sleep(5 * (attempt + 1))
    raise SystemExit("The model did not answer correctly 5 times; check the model id and your API credit.")


def cmd_list(a):
    import anthropic
    P.load_dotenv()
    for m in anthropic.Anthropic().models.list(limit=100).data:
        print(f"{m.id:40s} {m.display_name}")


def cmd_score(a):
    P.load_dotenv()
    model = a.model[0]
    texts = P.load_json("schema_texts.json", {})
    cache = P.load_json(cache_path(model), {})
    todo = [n for n in texts if n not in cache]
    print(f"{model}: {len(texts)} schemas, {len(todo)} still to assess")
    for i, n in enumerate(todo, 1):
        cache[n] = ask(model, texts[n]); P.save_json(cache_path(model), cache)
        print(f"{i:>3}/{len(todo)} {n:10s} overall={cache[n].get('overall')} grain={cache[n].get('grain')}")
    print(f"Saved {cache_path(model)}")


def cmd_validate(a):
    P.load_dotenv()
    model = a.model[0]
    data = P.load_json("llm_validation_descriptions.json", {})
    res = P.load_json(val_path(model), {})
    for name, d in data.items():
        for variant in ("basic", "rich"):
            key = f"{name}|{variant}"; res.setdefault(key, [])
            while len(res[key]) < a.repeats:
                res[key].append(ask(model, d[variant])); P.save_json(val_path(model), res)
            print(f"{name:10s} {variant:5s} overall={[r['overall'] for r in res[key]]}")
    print(f"Saved {val_path(model)}")


def read_candidates():
    f = "results_enum_sf1_median.csv" if os.path.exists("results_enum_sf1_median.csv") else "results_enum_sf1.csv"
    rows = [r for r in csv.DictReader(open(f, encoding="utf-8"))]
    out = []
    for r in rows:
        adm = r["valid"] == "True" and r["grain_ok"] == "True" and float(r["info_preserved"]) >= 0.999
        if r["id"].startswith("S") and adm:
            out.append({"id": r["id"], "K1_ms": float(r["K1_ms"]), "K2_MB": float(r["K2_MB"]),
                        "K3_joins": int(r["K3_joins"])})
    return out, f


def experts():
    ex = [e for e in [LV.read_expert("expert_scores.csv")] +
          [LV.read_expert(p) for p in sorted(glob.glob("expert_scores_ind*.csv"))] if e]
    if not ex: return None
    labs = ex[0].keys()
    return {l: {asp: statistics.mean(e[l][asp] for e in ex) for asp in LV.ASPECTS} for l in labs}, len(ex)


def cmd_compare(a):
    models = [HAIKU] + [m for m in a.model if m != HAIKU]
    cand, src = read_candidates()
    ids = [c["id"] for c in cand]
    caches = {m: P.load_json(cache_path(m), {}) for m in models}
    rows, summary = [], []
    base = {}
    for m in models:
        c = caches[m]
        miss = [i for i in ids if i not in c]
        if miss:
            print(f"{m}: {len(miss)} candidates not scored yet - run: python llm_models.py score --model {m}")
            continue
        k4 = [c[i]["overall"] for i in ids]
        if m == HAIKU: base = dict(zip(ids, k4))
        items = [dict(x, K4=c[x["id"]]["overall"]) for x in cand]
        f3 = {r["id"] for r in P.pareto(items, use_llm=False)}
        f4 = {r["id"] for r in P.pareto(items, use_llm=True)}
        fastest = min(items, key=lambda r: r["K1_ms"])["id"]
        claims = sum(bool(LV.GRAIN_CLAIM.search(c[i].get("justification", ""))) for i in ids if c[i] and i[1] == "1")
        n_r1 = sum(1 for i in ids if i[1] == "1")
        s = {"model": m, "candidates": len(ids),
             "K4_min": min(k4), "K4_max": max(k4), "K4_mean": round(statistics.mean(k4), 2),
             "distinct_K4": len(set(k4)),
             "spearman_K4_vs_haiku": LV.spearman(k4, [base[i] for i in ids]) if base else "",
             "front_K1_K3": len(f3), "front_K1_K4": len(f4), "added_by_K4": len(f4 - f3),
             "fastest_in_front_K1_K4": fastest in f4,
             "R1_candidates_with_mixed_grain_claim": f"{claims}/{n_r1}"}
        for b in ("original", "star", "heuristic"):
            if b in c: s[f"K4_{b}"] = c[b]["overall"]
        summary.append(s)
        for i in ids:
            rows.append({"model": m, "id": i, "K4": c[i]["overall"], "grain": c[i].get("grain"),
                         "justification": c[i].get("justification", "")})

    print(f"K1-K3 from {src}\n")
    for s in summary:
        print(f"== {s['model']}")
        for k, v in s.items():
            if k != "model": print(f"   {k:38s} {v}")

    ex = experts()
    val = []
    if ex:
        exp, n_exp = ex
        data = P.load_json("llm_validation_descriptions.json", {})
        names = list(data); labs = [data[n]["label"] for n in names]
        print(f"\nAgreement with the expert scores (mean of {n_exp} evaluator(s)) on the 9 E5 schemas:")
        for m in models:
            res = P.load_json(val_path(m), {})
            if not all(f"{n}|basic" in res for n in names):
                print(f"   {m}: not validated yet - run: python llm_models.py validate --model {m}"); continue
            for v in ("basic", "rich"):
                for asp in ("overall", "grain"):
                    e = [exp[l][asp] for l in labs]
                    l = [statistics.mean(r[asp] for r in res[f"{n}|{v}"]) for n in names]
                    r_ = {"model": m, "description": v, "aspect": asp,
                          "MAE": round(statistics.mean(abs(x - y) for x, y in zip(e, l)), 2),
                          "spearman": LV.spearman(e, l)}
                    val.append(r_)
                    print(f"   {m:32s} {v:5s} {asp:7s} MAE={r_['MAE']:<5} Spearman={r_['spearman']}")
            heur = statistics.mean(r["grain"] for r in res["heuristic|basic"])
            print(f"   {m:32s} grain score of the heuristic schema (the only real grain problem): {heur:.1f}")

    P.write_csv("results_llm_models_summary.csv", summary)
    if rows: P.write_csv("results_llm_models_scores.csv", rows)
    if val: P.write_csv("results_llm_models_validation.csv", val)
    print("\nSaved results_llm_models_summary.csv, results_llm_models_scores.csv"
          + (", results_llm_models_validation.csv" if val else ""))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["list", "score", "validate", "compare"])
    ap.add_argument("--model", action="append", default=[])
    ap.add_argument("--repeats", type=int, default=3)
    a = ap.parse_args()
    if a.command in ("score", "validate") and len(a.model) != 1:
        raise SystemExit("Give exactly one --model")
    {"list": cmd_list, "score": cmd_score, "validate": cmd_validate, "compare": cmd_compare}[a.command](a)
