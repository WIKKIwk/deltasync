"""Plot single-status latency against subscriber count for the article and README."""
import json
from math import log10
from pathlib import Path
from statistics import median

from report import ENGINES
from scale import LOADS


def ordinate(ms):
    # Equal vertical distances represent equal ratios of latency.
    return 350 - 100 * log10(ms)


def cover(data):
    shapes = [
        '<circle r="5" fill="#111"/>',
        '<rect x="-5" y="-5" width="10" height="10" fill="white"/>',
        '<path d="M0 -6 L6 5 H-6 Z" fill="white"/>',
    ]
    lines = ['''<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 800 420" role="img" aria-labelledby="title desc">
  <title id="title">Single-status delivery latency by subscriber count</title>
  <desc id="desc">The points show median p95 latency for three trials, with the minimum and maximum marked. The vertical scale is logarithmic.</desc>
  <rect width="800" height="420" fill="white"/>
  <g font-family="Georgia, 'Times New Roman', serif" fill="#111" font-size="18">
    <text x="78" y="26">Delivery latency, p95 (ms)</text>''']
    for tick in (1, 2, 5, 10, 20, 50, 100, 200, 500, 1000):
        y = ordinate(tick)
        lines.append(f'    <path d="M78 {y:.2f}H595" stroke="#d4d4d4"/>')
        lines.append(f'    <text x="65" y="{y+6:.2f}" text-anchor="end">{tick:,}</text>')
    lines.append('    <path d="M78 50V350H595" fill="none" stroke="#111"/>')
    for n in LOADS:
        x = 78 + n * .245
        lines.append(f'    <path d="M{x} 350v6" stroke="#111"/>')
        lines.append(f'    <text x="{x}" y="378" text-anchor="middle">{n:,}</text>')
    lines.append('    <text x="337" y="409" text-anchor="middle">Concurrent subscribers</text>')
    for (key, label), marker, dash in zip(ENGINES.items(), shapes, ["none", "9 5", "2 4"]):
        points, symbols = [], []
        for n in LOADS:
            sample = data[str(n)][key]["status"]["p95"]
            x = 78 + n * .245
            y = ordinate(median(sample))
            low, high = ordinate(max(sample)), ordinate(min(sample))
            points.append(f"{x},{y:.2f}")
            symbols.append(f'''      <g>
        <title>{label}, {n:,} subscribers, {median(sample):.3f} ms</title>
        <path d="M{x} {low:.2f}V{high:.2f}M{x-5} {low:.2f}h10M{x-5} {high:.2f}h10" stroke-width="1"/>
        <g transform="translate({x} {y:.2f})">{marker}</g>
      </g>''')
        lines.append('    <g stroke="#111" stroke-width="2" fill="none">')
        lines.append(f'      <polyline stroke-dasharray="{dash}" points="{" ".join(points)}"/>')
        lines.extend(symbols)
        lines.append('    </g>')
        lines.append(f'    <text x="608" y="{y+5:.2f}">{label}</text>')
    lines.append("  </g>\n</svg>")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2] / "site"
    (root / "cover.svg").write_text(cover(json.loads((root / "data.json").read_text())))
