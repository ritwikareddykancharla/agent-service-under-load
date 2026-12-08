"""Small builder for clean .excalidraw architecture diagrams.

Layout rules this is meant to enforce by hand: boxes on a grid, arrows horizontal or vertical
(elbows allowed), no arrow crossing a box or another arrow, labels beside arrows and not on them.

    d = Diagram()
    d.title("...", "...")
    d.group(x, y, w, h, "label")
    d.box("api", x, y, w, h, "HTTP API\nline two", bg=BLUE)
    d.arrow([(x1, y1), (x2, y2)], start="api", end="store", label="commit", label_at=(x, y))
    d.save("doc/architecture.excalidraw")
"""
import json
import zlib

INK = "#1e1e1e"
GRAY = "#868e96"
RED = "#e03131"
BG_GRAY = "#f1f3f5"
BG_BLUE = "#dbe4ff"
BG_GREEN = "#d3f9d8"
BG_YELLOW = "#fff3bf"
BG_RED = "#ffe3e3"
BG_VIOLET = "#e5dbff"
BG_ORANGE = "#ffe8cc"
STROKE_BLUE = "#3b5bdb"
STROKE_GREEN = "#2f9e44"
STROKE_YELLOW = "#f08c00"
STROKE_VIOLET = "#6741d9"
LH = 1.25


class Diagram:
    def __init__(self) -> None:
        self.els: list[dict] = []
        self.by_id: dict[str, dict] = {}

    def _base(self, id_: str, type_: str, x: float, y: float, w: float, h: float, **kw) -> dict:
        seed = zlib.crc32(id_.encode()) or 1
        e = {
            "id": id_, "type": type_, "x": x, "y": y, "width": w, "height": h, "angle": 0,
            "strokeColor": INK, "backgroundColor": "transparent", "fillStyle": "solid", "strokeWidth": 2,
            "strokeStyle": "solid", "roughness": 1, "opacity": 100, "groupIds": [], "frameId": None,
            "roundness": None, "seed": seed, "version": 1, "versionNonce": seed ^ 0x5F5F5F, "isDeleted": False,
            "boundElements": [], "updated": 1796740000000, "link": None, "locked": False,
        }
        e.update(kw)
        self.els.append(e)
        self.by_id[id_] = e
        return e

    def text(self, x: float, y: float, text: str, size: int = 16, color: str = INK, align: str = "left",
             width: float | None = None, id_: str | None = None, container: str | None = None) -> dict:
        lines = text.split("\n")
        w = width if width is not None else max(len(s) for s in lines) * size * 0.56
        h = len(lines) * size * LH
        return self._base(
            id_ or f"t{len(self.els)}", "text", x, y, w, h, strokeColor=color, strokeWidth=1,
            text=text, originalText=text, fontSize=size, fontFamily=1, textAlign=align,
            verticalAlign="middle" if container else "top", containerId=container, lineHeight=LH,
            baseline=round(size * 0.88), autoResize=True)

    def title(self, title: str, subtitle: str = "", x: float = 40, y: float = 24) -> None:
        self.text(x, y, title, size=26)
        if subtitle:
            self.text(x, y + 42, subtitle, size=16, color=GRAY)

    def group(self, x: float, y: float, w: float, h: float, label: str, color: str = GRAY) -> None:
        i = len(self.els)
        self._base(f"g{i}", "rectangle", x, y, w, h, strokeColor=color, strokeWidth=1, strokeStyle="dashed",
                   roundness={"type": 3})
        self.text(x + 14, y + 10, label, size=15, color=color)

    def box(self, id_: str, x: float, y: float, w: float, h: float, text: str, bg: str = "#ffffff",
            stroke: str = INK, size: int = 16, dashed: bool = False, text_color: str | None = None) -> None:
        self._base(id_, "rectangle", x, y, w, h, backgroundColor=bg, strokeColor=stroke,
                   strokeStyle="dashed" if dashed else "solid", roundness={"type": 3})
        n = len(text.split("\n"))
        t = self.text(x, y + (h - n * size * LH) / 2, text, size=size, color=text_color or INK, align="center",
                      width=w, id_=f"{id_}_t", container=id_)
        self.by_id[id_]["boundElements"].append({"type": "text", "id": t["id"]})

    def arrow(self, pts: list[tuple[float, float]], start: str | None = None, end: str | None = None,
              label: str | None = None, label_at: tuple[float, float] | None = None, color: str = INK,
              dashed: bool = False, both: bool = False, width: int = 2) -> None:
        id_ = f"a{len(self.els)}"
        x, y = pts[0]
        rel = [[px - x, py - y] for px, py in pts]
        xs = [p[0] for p in rel]
        ys = [p[1] for p in rel]
        e = self._base(
            id_, "arrow", x, y, max(xs) - min(xs), max(ys) - min(ys), strokeColor=color, strokeWidth=width,
            strokeStyle="dashed" if dashed else "solid", points=rel, lastCommittedPoint=None,
            startBinding={"elementId": start, "focus": 0, "gap": 4} if start else None,
            endBinding={"elementId": end, "focus": 0, "gap": 4} if end else None,
            startArrowhead="arrow" if both else None, endArrowhead="arrow", elbowed=False)
        for ref in (start, end):
            if ref:
                self.by_id[ref]["boundElements"].append({"type": "arrow", "id": e["id"]})
        if label and label_at:
            self.text(label_at[0], label_at[1], label, size=14, color=color if color != INK else "#495057")

    def save(self, path: str) -> None:
        doc = {"type": "excalidraw", "version": 2, "source": "https://excalidraw.com", "elements": self.els,
               "appState": {"gridSize": None, "viewBackgroundColor": "#ffffff"}, "files": {}}
        with open(path, "w") as f:
            json.dump(doc, f, indent=1)
            f.write("\n")
