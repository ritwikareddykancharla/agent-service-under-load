"""Generates doc/architecture.excalidraw. Run from the repository root:

    python doc/make_architecture.py

The file it writes opens and edits normally at excalidraw.com. doc/architecture.svg is the
rendered copy shown in the README.
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from excal import BG_BLUE, BG_GRAY, BG_GREEN, BG_RED, BG_YELLOW, RED, STROKE_BLUE, STROKE_GREEN, STROKE_YELLOW, Diagram  # noqa: E402

d = Diagram()
d.title("Agent session service",
        "Black arrows: request path.   Red dashed arrows: provider A fails, then recovers.   All state is in process memory.")

# main row
d.box("clients", 40, 430, 170, 100, "Clients\n20 tenants", bg=BG_GRAY)
d.box("http", 270, 430, 190, 100, "HTTP front end\nFastAPI\nSSE responses", bg=BG_GRAY, size=15)
d.box("adm", 520, 430, 190, 100, "Admission\ntenant token bucket\nqueue bounds", size=15)
d.box("sched", 770, 430, 190, 100, "Fair scheduler\ntenant queues, weights\nconcurrency caps", size=15)
d.box("router", 1020, 430, 200, 100, "Provider router\nvalidates chunks\nretry budget, bulkheads", bg=BG_BLUE,
      stroke=STROKE_BLUE, size=15)
d.arrow([(210, 480), (270, 480)], start="clients", end="http")
d.arrow([(460, 480), (520, 480)], start="http", end="adm")
d.arrow([(710, 480), (770, 480)], start="adm", end="sched")
d.arrow([(960, 480), (1020, 480)], start="sched", end="router")

# providers
d.box("pa", 1400, 400, 220, 90, "Provider A (primary)\nsimulated or Bedrock", bg=BG_GREEN, stroke=STROKE_GREEN, size=15)
d.box("pb", 1400, 590, 220, 90, "Provider B (secondary)\nsimulated or Bedrock", bg=BG_GREEN, stroke=STROKE_GREEN,
      size=15)
d.arrow([(1220, 455), (1400, 455)], start="router", end="pa", label="stream", label_at=(1286, 430))

# upper row
d.box("metrics", 270, 250, 190, 90, "GET /metrics\nPrometheus text", size=15)
d.box("reject", 505, 250, 220, 90, "429 or 503 + Retry-After\nover tenant limit,\nor queue bound reached",
      bg=BG_YELLOW, stroke=STROKE_YELLOW, size=15)
d.box("breaker", 1020, 250, 200, 90, "Circuit breakers\nerrors: open\nslow calls: degraded", bg=BG_BLUE,
      stroke=STROKE_BLUE, size=15)
d.arrow([(365, 430), (365, 340)], start="http", end="metrics", label="scrape", label_at=(377, 376))
d.arrow([(615, 430), (615, 340)], start="adm", end="reject", label="refused", label_at=(627, 376))
d.arrow([(1120, 430), (1120, 340)], start="router", end="breaker", label="call outcomes", label_at=(1132, 376))

# return path
d.box("buffer", 1020, 640, 200, 100, "Session buffer\nbounded; slow client:\nbackpressure, then close", size=15)
d.arrow([(1120, 530), (1120, 640)], start="router", end="buffer", label="chunks", label_at=(1132, 576))
d.arrow([(1020, 690), (365, 690), (365, 530)], start="buffer", end="http", label="server-sent events",
        label_at=(620, 662))

# failure and recovery
d.arrow([(1220, 505), (1300, 505), (1300, 635), (1400, 635)], start="router", end="pb", color=RED, dashed=True,
        label="A fails or is slow:\nresume or prefer B,\nspill to A if B is full", label_at=(1312, 512))
d.arrow([(1020, 295), (865, 295), (865, 430)], start="breaker", end="sched", color=RED, dashed=True,
        label="open: capacity drops,\nsessions queue", label_at=(790, 246))
d.arrow([(1220, 295), (1510, 295), (1510, 400)], start="breaker", end="pa", color=RED, dashed=True,
        label="half-open probes pass:\ntraffic returns to A", label_at=(1270, 246))
d.box("down", 1020, 110, 200, 90, "Both breakers open:\nhold sessions (bounded),\nserve on recovery", bg=BG_RED, stroke=RED,
      size=15)
d.arrow([(1120, 250), (1120, 200)], start="breaker", end="down", color=RED, dashed=True)

d.save(str(pathlib.Path(__file__).resolve().parent / "architecture.excalidraw"))
