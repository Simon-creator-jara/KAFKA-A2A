from __future__ import annotations
import math
from typing import Dict, Any, List

def compute_formation(formation: str) -> Dict[str, Any]:
    f = (formation or "CIRCLE").strip().upper()
    if f not in ("CIRCLE", "STAR", "LINE"):
        f = "CIRCLE"

    cx, cy = 400.0, 300.0
    n = 15
    points: List[Dict[str, float]] = []

    def clamp(v, lo, hi):
        return max(lo, min(hi, v))

    if f == "CIRCLE":
        r = 180.0
        for i in range(n):
            a = 2 * math.pi * i / n
            x = cx + r * math.cos(a)
            y = cy + r * math.sin(a)
            points.append({"x": clamp(x, 50, 750), "y": clamp(y, 100, 550)})

    elif f == "LINE":
        x0, x1 = 120.0, 680.0
        y = 300.0
        for i in range(n):
            t = i / (n - 1)
            x = x0 + (x1 - x0) * t
            points.append({"x": clamp(x, 50, 750), "y": clamp(y, 100, 550)})

    else:  # STAR
        outer, inner = 200.0, 90.0
        vertices = []
        for k in range(10):
            a = -math.pi / 2 + k * math.pi / 5
            r = outer if k % 2 == 0 else inner
            vertices.append((cx + r * math.cos(a), cy + r * math.sin(a)))

        idx = 0
        seg = 0
        while len(points) < n:
            x0, y0 = vertices[idx]
            x1, y1 = vertices[(idx + 1) % 10]
            t = seg / 2
            x = x0 + (x1 - x0) * t
            y = y0 + (y1 - y0) * t
            points.append({"x": clamp(x, 50, 750), "y": clamp(y, 100, 550)})
            seg += 1
            if seg > 2:
                seg = 0
                idx = (idx + 1) % 10

    return {"formation": f, "points": points}