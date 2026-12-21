# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.5.2"]
# ///
"""Run from the project root: uv run pkg/anomaly/eval/stress/command/bench.py

Writes one JSON record per measurement to stdout. --suite repro prints the
small examples, including both output formats. No mocked queries or detectors.
"""

import argparse
import datetime as dt
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path

import duckdb

WORK = Path(".amp/in/orb-backup").resolve()
BIN = WORK / "bruin-stress"
START = dt.datetime(2025, 1, 1)
METRICS = ("sales", "visits", "conversion")
DIMS = ("market", "channel", "device")
METHODS = ("auto", "calibrated_blend", "shape", "change_point", "holt_winters")


def emit(kind, **fields):
    print(json.dumps(dict(kind=kind, **fields)), flush=True)


def stamp(bucket, grain="day"):
    t = START + dt.timedelta(**{grain + "s": bucket})
    return t.isoformat() + "Z" if t.hour else t.date().isoformat()


def key(obj):
    dims = obj.get("dimensions", {})
    return tuple(dims[d] for d in DIMS if d in dims)


def label(g, shape):
    values = []
    for n in shape:
        values.append(str(g % n))
        g //= n
    return tuple(values)


class CLI:
    def __init__(self, root):
        self.db = root / "data.db"
        self.config = root / ".bruin.yml"
        self.config.write_text(f"""default_environment: default
environments:
  default:
    connections:
      duckdb:
        - name: local-db
          path: {self.db}
""")
        self.models = root / "semantic"
        self.models.mkdir()

    def run(self, table="facts", grain="day", dims=1, metrics=METRICS, flags=(), plain=False, check=True):
        dimensions = "".join(f"  - name: {d}\n    type: string\n" for d in DIMS[:dims])
        (self.models / "shop.yml").write_text(f"""name: shop
source:
  connection: local-db
  table: {table}
dimensions:
  - name: ts
    type: time
    granularities:
      day: date_trunc('day', ts)
      hour: date_trunc('hour', ts)
{dimensions}metrics:
  - name: sales
    expression: sum(amount)
  - name: visits
    expression: count(*)
  - name: conversion
    expression: sum(converted) / count(*)
""")
        args = [
            BIN,
            "semantic",
            "anomalies",
            "--config-file",
            self.config,
            "--model",
            "shop",
            "--time",
            f"ts:{grain}",
            "-o",
            "plain" if plain else "json",
        ]
        for m in metrics:
            args.extend(("--metric", m))
        for d in DIMS[:dims]:
            args.extend(("--dimension", d))
        start = time.perf_counter()
        result = subprocess.run([*args, *flags, self.models], capture_output=True, timeout=120)
        ms = round((time.perf_counter() - start) * 1000, 1)
        out = result.stdout.decode()
        if result.returncode not in (0, 1) or not out or b"panic:" in result.stderr:
            raise RuntimeError((args, result.returncode, out[:500], result.stderr[:1000]))
        report = out if plain else json.loads(out)
        if check:
            assert "series" in report, (out[:500], result.stderr[:500])
            assert result.returncode == int("--fail-on-anomaly" in flags and bool(report["anomalies"]))
            assert len(report["queries"]) == 1 + bool(dims)
            assert report["metrics"] == list(metrics)
        return report, dict(ms=ms, size=len(result.stdout), code=result.returncode)


def generate(db, seed, grain, shape):
    """Skewed markets, weekly/daily seasonality, trend and shared traffic noise."""
    daily = grain == "day"
    length, cycle, first, stride, gap = (246, 7, 70, 13, 232) if daily else (600, 24, 168, 31, 552)
    dims = []
    divisor = 1
    for d, n in zip(DIMS, shape):
        dims.append(f"cast(g // {divisor} % {n} as varchar) as {d}")
        divisor *= n
    assert divisor == 12
    db.execute(f"""
        create or replace table clean as
        with traffic as (
            select b, round(3200 * (1 + .22*sin(2*pi()*b/{cycle}) + .0002*b
                  + (hash({seed},b)%1000/1000 - .5)*.08))::int as n
            from range({length}) t(b)
        ), events as (
            select b, i, floor(12 * pow(hash({seed},b,i,1)%1000000/1000000, 2))::int g
            from traffic, lateral range(n) t(i)
        )
        select b, g, {", ".join(dims)},
            timestamp '2025-01-01' + b * interval '1 {grain}'
                + (hash({seed},b,i,2)%{86400 if daily else 3600})::int * interval '1 second' ts,
            (20 + hash({seed},b,i,3)%161)::bigint * {10 ** (2 * (seed % 3))} amount,
            (hash({seed},b,i,4)%10000 < 1200 + 50*g)::int converted,
            hash({seed},b,i,5)%10000 as u
        from events
    """)
    # Match allocation by seed across both grains. The single affected group
    # alternates between the head, middle and tail of the distribution.
    cases = {}
    db.execute("create or replace table targets (b int, g int, volume int, rate int)")
    for j in range(12):
        b = first + j * stride
        scope = ("one", "three", "all")[j % 3]
        groups = {"one": [(0, 2, 10)[seed % 3]], "three": [0, 1, 3], "all": range(12)}[scope]
        direction = 1 if j % 2 == 0 else -1
        volume = j % 4 in (0, 3)
        cases[b] = (scope, direction, METRICS[:2] if volume else METRICS[2:])
        db.executemany(
            "insert into targets values (?,?,?,?)",
            [(b, g, direction if volume else 0, 0 if volume else direction) for g in groups],
        )
    # Duplicate or remove ~60% of visits. Conversion shocks flip outcomes
    # only, so denominator weights are fixed and attribution is identifiable.
    db.execute(f"""
        create or replace table facts as
        select c.* replace (case when rate=1 and u<1200 then 1
                                 when rate=-1 and u<6000 then 0 else converted end as converted)
        from clean c left join targets using (b,g)
        where b not between {gap} and {gap + (0 if daily else 23)}
          and (volume is distinct from -1 or u>=6000)
        union all select c.* from clean c join targets using (b,g) where volume=1 and u<6000
    """)
    # Counterfactual shares come from actual fact-table differences, independent
    # of Bruin forecasts. For conversion, use the delta in converted visits.
    deltas = {}
    for b, g, *values in db.sql("""
        with diff as (
            select b,g,amount,1,converted from facts semi join targets using (b,g)
            union all select b,g,-amount,-1,-converted from clean semi join targets using (b,g)
        ) select b,g,sum(a),sum(n),sum(c) from diff d(b,g,a,n,c) group by b,g order by b,g
    """).fetchall():
        for m, v in zip(METRICS, values):
            if m in cases[b][2] and v:
                deltas.setdefault((b, m), {})[label(g, shape)] = v
    assert len(deltas) == 18
    return cases, deltas, gap


def score(report, grain, cases, deltas, **tags):
    alerts = {(a["time"], a["metric"], key(a)): a for a in report["anomalies"]}
    for (b, metric), delta in deltas.items():
        scope, direction, _ = cases[b]
        ts = stamp(b, grain)

        def hit(group):
            a = alerts.get((ts, metric, group))
            return bool(a and a["score"] * direction > 0)

        total = alerts.get((ts, metric, ()), {})
        drivers = total.get("drivers", []) if hit(()) else []
        best = max(map(abs, delta.values()))
        leader = key(drivers[0]) if drivers else None
        share = drivers[0]["share"] if drivers else None
        actual = delta.get(leader, 0) / sum(delta.values())
        emit(
            "event",
            **tags,
            grain=grain,
            ts=ts,
            metric=metric,
            scope=scope,
            sign=direction,
            total=int(hit(())),
            affected=len(delta),
            hits=sum(map(hit, delta)),
            leader=leader,
            correct=int(abs(delta.get(leader, 0)) == best),
            share=share,
            truth=actual,
            error_pp=100 * abs(share - actual) if drivers else None,
        )


def quality(cli, seed, grain):
    shape = ((12,), (4, 3), (3, 2, 2))[((seed // 3) + (grain == "hour")) % 3]
    with duckdb.connect(cli.db) as db:
        cases, deltas, gap = generate(db, seed, grain, shape)
    for method in METHODS:
        flags = ("--method", method) if method != "auto" else ()
        clean, _ = cli.run("clean", grain, len(shape), flags=flags)
        assert len(clean["series"]) == 39
        assert clean["method"] == ("calibrated_ar" if method == "auto" else method)
        if method == "auto":
            assert clean["threshold"] == 3.5
        tags = dict(seed=seed, dims=len(shape), method=clean["method"], threshold=clean["threshold"])
        for s in clean["series"]:
            emit(
                "clean",
                **tags,
                grain=grain,
                metric=s["metric"],
                group=key(s),
                alarms=s["anomalies"],
                scored=sum(not p.get("warmup") for p in s["points"]),
            )
        report, _ = cli.run("facts", grain, len(shape), flags=flags)
        if method == "auto":
            # Cross-check the point values and dimension labels against the
            # independent SQL deltas before crediting any detector hits.
            def points(r):
                return {(s["metric"], key(s)): s["points"] for s in r["series"]}

            before, after = points(clean), points(report)
            for (b, metric), changes in deltas.items():
                for group, change in [*changes.items(), ((), sum(changes.values()))]:
                    p = after[metric, group][b]
                    assert p["time"] == stamp(b, grain)
                    diff = p["value"] - before[metric, group][b]["value"]
                    if metric == "conversion":
                        diff *= before["visits", group][b]["value"]
                    assert abs(diff - change) < 1e-6
            plain, _ = cli.run("facts", grain, len(shape), plain=True, check=False)
            compare(report, plain)
        score(report, grain, cases, deltas, **tags)
        for s in report["series"][:3]:
            outage = s["points"][gap : gap + s["filled_buckets"]]
            assert len(outage) == (1 if grain == "day" else 24) and all(p["value"] == 0 for p in outage)
            emit(
                "gap",
                **tags,
                grain=grain,
                metric=s["metric"],
                filled=len(outage),
                alerts=sum(bool(p.get("anomaly")) for p in outage),
            )


def monitor(cli, seed):
    with duckdb.connect(cli.db) as db:
        cases, deltas, gap = generate(db, seed, "day", (12,))
    full, _ = cli.run()
    for day in [*range(65, 121), gap, gap + 1]:
        date = stamp(day)
        flags = ("--last", "1", "--end-date", date + " 23:59:59", "--fail-on-anomaly")
        report, stats = cli.run(flags=flags)
        current = {(a["time"], a["metric"], key(a)) for a in report["anomalies"]}
        replay = {(a["time"], a["metric"], key(a)) for a in full["anomalies"] if a["time"] == date}
        emit(
            "monitor",
            seed=seed,
            day=day,
            date=date,
            last=report["series"][0]["points"][-1]["time"],
            injected=day in cases,
            alerts=len(current),
            stale=sum(t != date for t, _, _ in current),
            different=len(current ^ replay),
            gap=day == gap,
            **stats,
        )
        if day in cases:
            score(
                report,
                "day",
                cases,
                {k: v for k, v in deltas.items() if k[0] == day},
                seed=seed,
                method="monitor",
            )


def tail(cli, seed):
    # Hold the other 499 segments fixed between injections. A small and a
    # total-moving spike both stay below the 25th largest historical sum.
    with duckdb.connect(cli.db) as db:
        db.execute(f"""
            create or replace table base as
            select date '2025-01-01' + b::int ts,
                   floor(500 * pow(hash({seed},i,b,1)%1000000/1000000,2))::int::varchar market,
                   (80 + hash({seed},i,b,2)%41)::int amount
            from range(150) d(b), range(10000) r(i)
        """)
    for extra in (3500, 15000, 300000):
        with duckdb.connect(cli.db) as db:
            db.execute(f"""create or replace table facts as select * from base
                union all select date '{stamp(149)}','499',{extra}""")
        for cap in (25, 500):
            flags = ("--last", "1", "--max-series", str(cap))
            r, _ = cli.run(metrics=("sales",), flags=flags)
            assert len(r["series"]) == cap + 1 and r.get("skipped_series", 0) == 500 - cap
            seen = any(key(s) == ("499",) for s in r["series"])
            assert seen == (cap == 500)
            alerts = {key(a): a for a in r["anomalies"] if a["time"] == stamp(149)}
            spikes = {k: a for k, a in alerts.items() if a["direction"] == "spike"}
            top = spikes.get((), {}).get("drivers", [{}])[0]
            emit(
                "tail",
                seed=seed,
                extra=extra,
                cap=cap,
                total=int(() in spikes),
                hit=int(("499",) in spikes),
                leader=key(top),
                share=top.get("share"),
                deviation=top.get("deviation"),
                warnings=r.get("warnings"),
            )


def scale(cli, seed):
    for rows, groups in [
        (1000, 2),
        (100000, 25),
        (1000000, 25),
        (1000000, 500),
        (12000000, 25),
        (12000000, 500),
    ]:
        with duckdb.connect(cli.db) as db:
            db.execute(f"""
                create or replace table facts as
                select date '2025-01-01' + (i%120)::int ts,
                       floor({groups} * pow(hash({seed},i,1)%1000000/1000000,2))::int::varchar market,
                       (20 + hash({seed},i,2)%161)::int amount,
                       (hash({seed},i,3)%100 < 15)::int converted
                from range({rows}) t(i)
            """)
        for dims, metrics, cap in [
            (0, METRICS, 25),
            (1, METRICS[:1], 25),
            (1, METRICS, 25),
            *([(1, METRICS, 500)] if groups == 500 else []),
        ]:
            flags = ("--last", "1", "--max-series", str(cap))
            report, stats = cli.run(dims=dims, metrics=metrics, flags=flags)
            assert len(report["series"]) == len(metrics) * (1 + dims * min(cap, groups))
            if "visits" in metrics:
                assert sum(p["value"] for p in report["series"][1]["points"]) == rows
            emit(
                "scale",
                seed=seed,
                rows=rows,
                groups=groups,
                dims=dims,
                metrics=len(metrics),
                cap=cap,
                queries=len(report["queries"]),
                series=len(report["series"]),
                alarms=sum(s["anomalies"] for s in report["series"]),
                scored=sum(not p.get("warmup") for s in report["series"] for p in s["points"]),
                **stats,
            )
            del report


def compare(report, plain):
    alerts = report["anomalies"]
    assert f"({report['method']}, threshold {report['threshold']:g})" in plain
    assert plain.count(" (score ") == len(alerts)
    assert plain.count("└──") == sum(len(a.get("drivers", [])) for a in alerts)
    for a in alerts:
        header = f"{a['summary']} (score {a['score']:.1f})"
        assert header in plain
        block = plain.split(header, 1)[1].split("✘", 1)[0]
        for d in a.get("drivers", []):
            label = ", ".join(f"{k}={v}" for k, v in sorted(d["dimensions"].items()))
            pct = format(d["share"] * 100, ".0f" if d["share"] >= 0.1 else ".1f")
            assert any(
                f"{label}:" in line and f"({pct}% of the change)" in line for line in block.splitlines()
            ), (label, pct)
    assert all(w in plain for w in report.get("warnings", []))
    series = report["series"]
    assert f"{len(series)} series with {sum(len(s['points']) for s in series)} point" in plain
    if report.get("scored_series", 1) == 0:
        assert "none had enough history to score" in plain
    else:
        assert (f"found {len(alerts)} anomal" if alerts else "no anomalies found") in plain


def repro(cli):
    # Each SELECT is the complete fact table. Day 40 is 2025-02-10.
    def example(name, sql, *args, metric="sales"):
        with duckdb.connect(cli.db) as db:
            db.execute("create or replace table facts as " + sql)
        flags = ("--last", "1", "--fail-on-anomaly", *args)
        opts = dict(metrics=(metric,), flags=flags, check=False)
        report, stats = cli.run(**opts)
        plain, status = cli.run(**opts, plain=True)
        assert stats["code"] == status["code"]
        if "series" in report:
            compare(report, plain)
            report["series"] = [
                dict(
                    group=key(s),
                    last=s["points"][-1],
                    alerts=s["anomalies"],
                    filled=s.get("filled_buckets", 0),
                )
                for s in report["series"]
            ]
        else:
            assert report["error"] in plain
        emit(
            "repro",
            case=name,
            sql=sql,
            flags=flags,
            metric=metric,
            code=stats["code"],
            plain=plain,
            report=report,
        )

    days = "date '2025-01-01' + b::int"
    two = "from range(41) t(b), (values ('A'),('B')) m(market)"
    example(
        "opposite",
        f"""select {days} ts, market,
        if(market='A',if(b=40,990,1000),if(b=40,600,100)) amount {two}""",
        "--max-series",
        "1",
    )
    example(
        "weighted",
        f"""select {days} ts, market,
        (i < if(b=40,if(market='A',180,40),if(market='A',90,10)))::int converted
        {two}, lateral range(if(market='A',900,100)) r(i)""",
        metric="conversion",
    )
    example(
        "stale",
        f"""select {days} ts, market, if(market='B' and b=39,500,100) amount
        {two} where not (market='B' and b=40)""",
    )
    example("missing", f"select {days} ts, market, 100 amount {two} where b<40", "--end-date", "2025-02-10")
    example(
        "noon",
        f"select {days} + interval '12 hours' ts, market, if(b=40,500,100) amount {two}",
        "--end-date",
        "2025-02-10",
    )
    example(
        "noon-control",
        f"select {days} + interval '12 hours' ts, market, if(b=40,500,100) amount {two}",
        "--end-date",
        "2025-02-10 23:59:59",
    )
    example("history", f"select {days} ts, market, if(b=35,500,100) amount {two}")
    example("short", f"select {days} ts, market, 100 amount {two} where b<3")
    example("null", f"select {days} ts, if(market='A',null,'null') market, 100 amount {two}")
    example("alternate", f"select {days} ts, market, 100 amount {two} where b%2=0")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite", choices=("all", "quality", "tail", "monitor", "scale", "repro"), default="all"
    )
    parser.add_argument("--seeds", type=int, nargs="+", default=list(range(9)))
    args = parser.parse_args()
    WORK.mkdir(exist_ok=True, parents=True)
    os.environ.update(SF_DISABLE_MINICORE="true", TELEMETRY_OPTOUT="1", NO_COLOR="1")
    subprocess.run(["go", "build", "-tags", "no_duckdb_arrow", "-ldflags=-s -w", "-o", BIN, "."], check=True)
    if args.suite in ("all", "repro"):
        with tempfile.TemporaryDirectory(dir=WORK) as root:
            repro(CLI(Path(root)))
    for suite in (quality, tail, monitor, scale):
        if args.suite not in ("all", suite.__name__):
            continue
        for seed in args.seeds:
            with tempfile.TemporaryDirectory(dir=WORK) as root:
                cli = CLI(Path(root))
                if suite == quality:
                    for grain in ("day", "hour"):
                        quality(cli, seed, grain)
                else:
                    suite(cli, seed)


if __name__ == "__main__":
    main()
