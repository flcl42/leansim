"""Build the committee-proof report with SEACAST and TARTAN added.

Reads the fastsim campaign (one JSON row per run, as written by `fastsim ... proofs --out`) and the Shadow numbers of
leansim-html/reports/proof-propagation-data.json, and writes a self-contained HTML report plus its data file.

usage: python -I scripts/report_fastsim_proofs.py <fastsim-runs.jsonl> <out-dir>
"""
import html
import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SHADOW = REPO / "leansim-html" / "reports" / "proof-propagation-data.json"

# Fixed categorical order (validated: light and dark, adjacent CVD and normal-vision floors pass).
STRATEGIES = [
    ("gossipsub", "Whole proof on GossipSub", "#2a78d6", "#3987e5"),
    ("pieces", "Pieces on GossipSub", "#eb6834", "#d95926"),
    ("announce_pull", "Announce and pull", "#1baf7a", "#199e70"),
    ("waggle", "Pieces on Waggle", "#eda100", "#c98500"),
    ("seacast", "SEACAST", "#e87ba4", "#d55181"),
    ("tartan", "TARTAN", "#008300", "#0ca30c"),
]
NAME = {k: n for k, n, _, _ in STRATEGIES}
SLOT = {k: i + 1 for i, (k, _, _, _) in enumerate(STRATEGIES)}
NEW = {"seacast", "tartan"}


def load(path):
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def key(r):
    return (r["strategy"], r["copies"], r.get("mesh") or "-")


def group(rows):
    g = {}
    for r in rows:
        g.setdefault(key(r), []).append(r)
    return g


def mean(rs, f):
    vals = [r[f] for r in rs if isinstance(r[f], (int, float)) and r[f] != float("inf")]
    return statistics.mean(vals) if vals else float("inf")


def fmt(x, d=2):
    if x is None:
        return "–"
    if x == float("inf") or (isinstance(x, str) and x.lower() == "infinity"):
        return "not all"
    return f"{x:.{d}f}"


def cell(rs, f, d=2):
    by_seed = {r["seed"]: r for r in rs}
    return " / ".join(fmt(by_seed[s][f], d) if s in by_seed else "–" for s in (42, 43))


def one_copy(copies):
    return 16 * copies * 0.2


# ---------------------------------------------------------------- charts (inline SVG, hover via data-tip)

def nice_ticks(vmax, n=5):
    """Round tick step (1, 2, 2.5 or 5 × 10^k) covering [0, vmax]."""
    import math
    raw = vmax / n
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    count = math.ceil(vmax / step)
    return step, count


def bar_chart(items, unit, title):
    """Horizontal bars: items = [(strategy, value, label)]."""
    width, row, left, right = 720, 34, 210, 70
    step, count = nice_ticks(max(v for _, v, _ in items) * 1.05)
    vmax = step * count
    h = row * len(items) + 30
    out = [f'<svg viewBox="0 0 {width} {h}" role="img" aria-label="{html.escape(title)}" class="chart">']
    for t in range(0, count + 1):
        x = left + (width - left - right) * t / count
        out.append(f'<line x1="{x:.1f}" y1="4" x2="{x:.1f}" y2="{h - 24}" class="grid"/>')
        out.append(f'<text x="{x:.1f}" y="{h - 8}" class="tick" text-anchor="middle">{step * t:g}</text>')
    for i, (k, v, label) in enumerate(items):
        y = 8 + i * row
        w = (width - left - right) * v / vmax
        cls = " new" if k in NEW else ""
        out.append(f'<text x="{left - 10}" y="{y + 17}" class="cat{cls}" text-anchor="end">{html.escape(NAME[k])}</text>')
        out.append(f'<rect x="{left}" y="{y + 4}" width="{w:.1f}" height="20" rx="4" class="s{SLOT[k]}" '
                   f'data-tip="{html.escape(NAME[k])}: {label}"/>')
        out.append(f'<text x="{left + w + 6:.1f}" y="{y + 18}" class="val">{label}</text>')
    out.append(f'<text x="{width - 4}" y="{h - 8}" class="tick" text-anchor="end">{unit}</text>')
    out.append("</svg>")
    return "\n".join(out)


def line_chart(series, xs, unit, title, ymin=0.0):
    """series = [(strategy, [y for x in xs])]; one axis; legend + direct end labels."""
    width, height, left, right, top, bottom = 720, 300, 56, 210, 22, 40
    ys = [y for _, vals in series for y in vals if y is not None and y != float("inf")]
    step, count = nice_ticks(max(ys) * 1.05)
    ymax = step * count
    pw, ph = width - left - right, height - top - bottom

    def px(i):
        return left + pw * i / (len(xs) - 1)

    def py(v):
        return top + ph * (1 - (v - ymin) / (ymax - ymin))

    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{html.escape(title)}" class="chart">']
    for t in range(0, count + 1):
        v = step * t
        out.append(f'<line x1="{left}" y1="{py(v):.1f}" x2="{left + pw}" y2="{py(v):.1f}" class="grid"/>')
        out.append(f'<text x="{left - 8}" y="{py(v) + 4:.1f}" class="tick" text-anchor="end">{v:g}</text>')
    for i, x in enumerate(xs):
        out.append(f'<text x="{px(i):.1f}" y="{height - 18}" class="tick" text-anchor="middle">{x}</text>')
    out.append(f'<text x="{left + pw / 2:.1f}" y="{height - 2}" class="tick" text-anchor="middle">proofs per committee</text>')
    out.append(f'<text x="{left - 8}" y="{top - 10}" class="tick" text-anchor="end">{unit}</text>')
    ends = []
    for k, vals in series:
        pts = [(px(i), py(v), v) for i, v in enumerate(vals) if v is not None and v != float("inf")]
        if not pts:
            continue
        d =" ".join(("M" if j == 0 else "L") + f"{x:.1f},{y:.1f}" for j, (x, y, _) in enumerate(pts))
        out.append(f'<path d="{d}" class="line s{SLOT[k]}"/>')
        for i, (x, y, v) in enumerate(pts):
            out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="5" class="dot s{SLOT[k]}" '
                       f'data-tip="{html.escape(NAME[k])}, {xs[i]} per committee: {v:.2f} {unit}"/>')
        ends.append([pts[-1][1], k, pts[-1][2]])
    ends.sort()
    for j in range(1, len(ends)):
        ends[j][0] = max(ends[j][0], ends[j - 1][0] + 15)
    for y, k, v in ends:
        cls = " new" if k in NEW else ""
        out.append(f'<text x="{left + pw + 10}" y="{y + 4:.1f}" class="lab{cls}">{html.escape(NAME[k])} {v:.2f}</text>')
    out.append("</svg>")
    return "\n".join(out)


def legend(keys):
    return '<div class="legend">' + "".join(
        f'<span><i class="sw s{SLOT[k]}"></i>{html.escape(NAME[k])}</span>' for k in keys) + "</div>"


# ---------------------------------------------------------------- page

def main():
    runs = load(sys.argv[1])
    out_dir = Path(sys.argv[2])
    out_dir.mkdir(parents=True, exist_ok=True)
    shadow = json.loads(SHADOW.read_text(encoding="utf-8"))
    g = group(runs)
    sg = group(shadow["rows"])

    def m(strategy, copies, f, mesh=None):
        k = (strategy, copies, mesh or ("4/8/12" if strategy == "gossipsub" else "3/4/6" if strategy == "pieces" else "-"))
        return mean(g.get(k, []), f) if k in g else None

    main_keys = ["gossipsub", "announce_pull", "waggle", "seacast", "tartan"]
    four = [(k, m(k, 4, "p95")) for k in ["gossipsub", "pieces", "announce_pull", "waggle", "seacast", "tartan"]]
    all_keys = [k for k, v in four if v is not None]
    four = [(k, v) for k, v in four if v is not None and v != float("inf")]
    four.sort(key=lambda kv: kv[1])
    best = four[0][0]
    hero = bar_chart([(k, v, f"{v:.2f} s") for k, v in four], "s", "95th-percentile host ready, four proofs per committee")
    lines_p95 = line_chart([(k, [m(k, c, "p95") for c in (1, 2, 4)]) for k in main_keys], [1, 2, 4], "s",
                           "95th-percentile ready against proofs per committee")
    lines_mb = line_chart([(k, [m(k, c, "mb") for c in (1, 2, 4)]) for k in main_keys], [1, 2, 4], "MB",
                          "MB written per host against proofs per committee")
    copies_bar = bar_chart(sorted([(k, m(k, 4, "mb") / one_copy(4), f"{m(k, 4, 'mb') / one_copy(4):.2f}×")
                                   for k in all_keys], key=lambda t: t[1]), "× one copy",
                           "Bytes written per host as a multiple of one copy, four proofs per committee")

    def table_rows(copies):
        body = []
        order = ["announce_pull", "gossipsub", "pieces", "waggle", "seacast", "tartan"]
        cand = []
        for k in order:
            for mesh in (["4/8/12", "3/4/6"] if k == "gossipsub" else ["3/4/6"] if k == "pieces" else ["-"]):
                rs = g.get((k, copies, mesh))
                if rs:
                    cand.append((k, mesh, rs))
        if not cand:
            return ""
        bestp95 = min(mean(rs, "p95") for _, _, rs in cand)
        for k, mesh, rs in cand:
            shade = ' class="best"' if mean(rs, "p95") == bestp95 else ""
            label = NAME[k] + (f", mesh {mesh}" if mesh != "-" else "")
            new = ' <span class="tag">new</span>' if k in NEW else ""
            by_seed = {r["seed"]: r for r in rs}
            xs = " / ".join(fmt(by_seed[s]["mb"] / one_copy(copies), 2) if s in by_seed else "–" for s in (42, 43))
            body.append(f"<tr{shade}><td>{html.escape(label)}{new}</td><td>{cell(rs, 'p50')}</td><td>{cell(rs, 'p95')}</td>"
                        f"<td>{cell(rs, 'last')}</td><td>{cell(rs, 'by4', 0)}</td><td>{cell(rs, 'mb')}</td><td>{xs}</td></tr>")
        return "\n".join(body)

    tables = ""
    for c in (1, 2, 4):
        tables += (f'<tr class="grp"><td colspan="7">{["One", "Two", "", "Four"][c - 1]} proof{"s" if c > 1 else ""} per committee: '
                   f'{16 * c} proofs, {one_copy(c):.2f} MB per host for one copy of each</td></tr>\n' + table_rows(c))

    # calibration against Shadow for the four strategies of the original report
    calib = []
    for k, mesh in [("announce_pull", None), ("gossipsub", "4/8/12"), ("gossipsub", "3/4/6"), ("pieces", "3/4/6"), ("waggle", None)]:
        for c in (1, 2, 4):
            srs = [r for r in shadow["rows"] if r["strategy"] == k and r["copies"] == c and (mesh is None or r.get("mesh") == mesh)]
            frs = g.get((k, c, mesh or "-"))
            if not srs or not frs:
                continue
            calib.append(f"<tr><td>{html.escape(NAME[k])}{', mesh ' + mesh if mesh else ''}</td><td>{c}</td>"
                         f"<td>{mean(srs, 'p50'):.2f} → {mean(frs, 'p50'):.2f}</td><td>{mean(srs, 'p95'):.2f} → {mean(frs, 'p95'):.2f}</td>"
                         f"<td>{mean(srs, 'mb'):.1f} → {mean(frs, 'mb'):.1f}</td></tr>")

    single = [(k, c) for (k, c, mesh), rs in sorted(g.items()) if len({r["seed"] for r in rs}) == 1]
    single_note = ""
    if single:
        names = ", ".join(f"{NAME[k]} with {c} proof{'s' if c > 1 else ''} per committee" for k, c in single)
        single_note = (f" {names} ran seed 42 only: the seed-43 run needed more memory than the workstation had left,"
                       " so its numbers are one seed, not a mean.")

    def kv(k, c, f):
        v = m(k, c, f)
        return "–" if v is None or v == float("inf") else f"{v:.2f}"

    bmb = m("gossipsub", 4, "mb")
    tmb = m(best, 4, "mb")
    data = {
        "about": "Numbers behind proof-propagation-seacast-tartan.html. fastsim rows, one per run; Shadow rows are in proof-propagation-data.json.",
        "simulator": "fastsim (packet-level discrete-event simulator, C#/.NET 11), see fastsim/README.md",
        "rows": runs,
    }
    (out_dir / "proof-propagation-seacast-tartan-data.json").write_text(json.dumps(data, indent=1), encoding="utf-8")

    page = TEMPLATE
    for a, b in {
        "{{HERO}}": hero, "{{LINES_P95}}": lines_p95, "{{LINES_MB}}": lines_mb, "{{COPIES_BAR}}": copies_bar,
        "{{LEGEND}}": legend(main_keys), "{{TABLES}}": tables, "{{CALIB}}": "\n".join(calib),
        "{{BEST}}": html.escape(NAME[best]),
        "{{B95}}": kv("gossipsub", 4, "p95"), "{{T95}}": kv(best, 4, "p95"),
        "{{BLAST}}": kv("gossipsub", 4, "last"), "{{TLAST}}": kv(best, 4, "last"),
        "{{BMB}}": f"{bmb:.1f}", "{{TMB}}": f"{tmb:.1f}",
        "{{T_TAR}}": kv("tartan", 4, "p95"), "{{T_SEA}}": kv("seacast", 4, "p95"), "{{T_WAG}}": kv("waggle", 4, "p95"),
        "{{T_AP}}": kv("announce_pull", 4, "p95"), "{{MB_TAR}}": kv("tartan", 4, "mb"), "{{MB_SEA}}": kv("seacast", 4, "mb"),
        "{{MB_WAG}}": kv("waggle", 4, "mb"), "{{MB_AP}}": kv("announce_pull", 4, "mb"),
        "{{T1_TAR}}": kv("tartan", 1, "p95"), "{{T1_WAG}}": kv("waggle", 1, "p95"), "{{T1_SEA}}": kv("seacast", 1, "p95"),
        "{{L_TAR}}": kv("tartan", 4, "last"), "{{L_WAG}}": kv("waggle", 4, "last"), "{{L_SEA}}": kv("seacast", 4, "last"),
        "{{RUNS}}": str(len(runs)),
        "{{SINGLE}}": html.escape(single_note),
        "{{RANKING}}": ranking(m),
    }.items():
        page = page.replace(a, b)
    (out_dir / "proof-propagation-seacast-tartan.html").write_text(page, encoding="utf-8")
    print("wrote", out_dir)


def ranking(m):
    """Plain-language ranking by 95th percentile for each number of proofs per committee."""
    parts = []
    for c in (1, 2, 4):
        vals = []
        for k in ["gossipsub", "pieces", "announce_pull", "waggle", "seacast", "tartan"]:
            v = m(k, c, "p95")
            if v is not None:
                vals.append((v, k))
        if not vals:
            continue
        vals.sort()
        txt = ", ".join(f"{NAME[k]} {('%.2f s' % v) if v != float('inf') else 'not every host ready'}" for v, k in vals)
        parts.append(f"With {c} proof{'s' if c > 1 else ''} per committee, ordered by the 95th percentile: {txt}.")
    return " ".join(parts)


TEMPLATE = (Path(__file__).resolve().parent / "report_fastsim_proofs.template.html").read_text(encoding="utf-8")

if __name__ == "__main__":
    main()
