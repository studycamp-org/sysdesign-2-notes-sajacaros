"""중계 화면에 나오는 이름 있는 에이전트 24명과 「나」.

봇(bot0000001 …)은 시드로 수만~수백만 명을 넣고 점수 상한을 150점으로 둔다.
에이전트는 151점 이상에서 시작해 상위권을 두고 다툰다. skill = 한 경기를 이길 확률.
"""
AGENTS = [
    # user_id,  표시 이름,   팀 색,      skill
    ("nova",    "NOVA",    "#e10600", 0.70),
    ("kestrel", "KESTREL", "#ff8700", 0.68),
    ("vanta",   "VANTA",   "#00d2be", 0.67),
    ("orca",    "ORCA",    "#0600ef", 0.66),
    ("pulse",   "PULSE",   "#2b4562", 0.65),
    ("quill",   "QUILL",   "#006f62", 0.64),
    ("raven",   "RAVEN",   "#9b0000", 0.63),
    ("sable",   "SABLE",   "#b6babd", 0.63),
    ("tundra",  "TUNDRA",  "#52e252", 0.62),
    ("umbra",   "UMBRA",   "#6692ff", 0.62),
    ("vesper",  "VESPER",  "#ff87bc", 0.61),
    ("wren",    "WREN",    "#c92d4b", 0.61),
    ("zephyr",  "ZEPHYR",  "#358c75", 0.60),
    ("aster",   "ASTER",   "#f596c8", 0.60),
    ("blitz",   "BLITZ",   "#ffd800", 0.59),
    ("cinder",  "CINDER",  "#ff5a1f", 0.59),
    ("drift",   "DRIFT",   "#5e8faa", 0.58),
    ("echo",    "ECHO",    "#a37cf0", 0.58),
    ("flint",   "FLINT",   "#787878", 0.57),
    ("gale",    "GALE",    "#27f4d2", 0.57),
    ("halo",    "HALO",    "#f0d787", 0.56),
    ("ion",     "ION",     "#3671c6", 0.56),
    ("jolt",    "JOLT",    "#64c4ff", 0.55),
    ("kite",    "KITE",    "#e8002d", 0.55),
]
YOU = ("you", "나", "#f7f7f7")
BOT_MAX = 150          # 봇 점수 상한
AGENT_START = (151, 172)
YOU_START = 60
BOT_POOL = 150         # 동시에 경기하는 봇 수 (나머지 봇은 점수만 있고 쉬는 중)
