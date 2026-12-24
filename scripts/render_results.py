"""Render an accessible, standalone SVG from verified aggregate counts."""
import json
from pathlib import Path
data=json.loads(Path("results/live_verification.json").read_text())["daily_counts"]
w,h=880,400
parts=['<svg xmlns="http://www.w3.org/2000/svg" width="880" height="400" viewBox="0 0 880 400" role="img" aria-label="Active earthquake counts by UTC day, January 1–7, 2025, verified USGS data">','<rect width="880" height="400" fill="#f7f9fb"/>','<g font-family="Arial,sans-serif" fill="#142c42">','<text x="40" y="43" font-size="25" font-weight="bold">From mutable catalog to analytical dataset</text>','<text x="40" y="72" font-size="15">2,850 eligible earthquakes · worldwide · January 1–7, 2025 (UTC)</text>']
for tick in [0,200,400,600]:
 y=325-tick*0.37
 parts.append(f'<line x1="75" x2="840" y1="{y}" y2="{y}" stroke="#d6e0e8"/><text x="65" y="{y+5}" text-anchor="end" font-size="12">{tick}</text>')
for i,(day,n) in enumerate(data.items()):
 x=95+i*106;y=325-n*.37
 parts.append(f'<rect x="{x}" y="{y}" width="72" height="{n*.37}" rx="3" fill="#277c85"/><text x="{x+36}" y="{y-8}" text-anchor="middle" font-size="15" font-weight="bold">{n}</text><text x="{x+36}" y="347" text-anchor="middle" font-size="13">Jan {int(day[-2:])}</text>')
parts.append('<text x="40" y="383" font-size="12" fill="#475c6b">Source: USGS Earthquake Catalog · retrieved 24 Dec 2026 · active, validated earthquake records only</text></g></svg>')
Path("results/daily_activity.svg").write_text("".join(parts)+"\n")
