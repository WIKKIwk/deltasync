"""Create the README and social preview from the measured per-trial p95s."""
import json
from pathlib import Path
from statistics import median

from report import ENGINES


def cover(data):
    points = [median(data["2000"][engine]["status"]["p95"]) for engine in ENGINES]
    out = ['''<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630" role="img" aria-labelledby="title alt">
  <title id="title">DeltaSync · One change. 2,000 readers.</title>
  <desc id="alt">Median of three p95 measurements for one status update on a shared feed of 100,000 rows, in milliseconds.</desc>
  <defs>
    <pattern id="grid" width="22" height="22" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r="1" fill="#8df2cb" opacity=".15"/></pattern>
  </defs>
  <rect width="1200" height="630" fill="#092826"/>
  <rect width="1200" height="630" fill="url(#grid)"/>
  <g font-family="Arial, Helvetica, sans-serif" fill="#f3faf5">
    <path transform="translate(58 43)" fill="#52e6ac" d="M20 2 39 36H1l11-20 5 9-2 4h12L16 9Z"/>
    <text x="111" y="76" font-size="36" font-weight="bold" letter-spacing="-1">DeltaSync</text>
    <text x="1138" y="73" text-anchor="end" font-size="18" letter-spacing="2" fill="#a9cfc7">POSTGRESQL  /  LIVE DELIVERY</text>
    <text x="58" y="182" font-size="79" font-weight="bold" letter-spacing="-3">One change. <tspan fill="#52e6ac">2,000 readers.</tspan></text>
    <text x="62" y="238" font-size="27" fill="#c1ded4">One status update   ·   100,000 rows   ·   SQL to client receipt, p95</text>''']
    for i, (engine, value, color) in enumerate(zip(ENGINES.values(), points, ["#52e6ac", "#acaaff", "#f5ba85"])):
        y = 309 + 83*i
        w = 561*value/max(points)
        out.append(f'''    <text x="62" y="{y+10}" font-size="28" font-weight="bold">{engine}</text>
    <rect x="350" y="{y-13}" width="561" height="26" rx="5" fill="#21403e"/>
    <rect x="350" y="{y-13}" width="{w:.2f}" height="26" rx="5" fill="{color}"/>
    <text x="1138" y="{y+10}" text-anchor="end" font-size="33" font-weight="bold" fill="{color}">{value:,.2f} ms</text>''')
    out.append('''    <path d="M62 537H1138" stroke="#3f605b"/>
    <text x="62" y="584" font-size="22" fill="#c1ded4">Median of 3 trials   ·   Self-hosted   ·   Warm readers</text>
    <text x="1138" y="584" font-size="22" text-anchor="end" fill="#52e6ac">Explore the measurements ↗</text>
  </g>
</svg>''')
    return "\n".join(out)+"\n"


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2] / "site"
    (root/"cover.svg").write_text(cover(json.loads((root/"data.json").read_text())))
