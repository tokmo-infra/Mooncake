"""Render the exact production adapter sources with site-specific settings."""

import json
from pathlib import Path
import sys

if __name__ == "__main__":
    configuration = json.loads(Path(sys.argv[1]).read_text())
    dest = Path(sys.argv[2])
    dest.mkdir(exist_ok=True)
    for name in ("k31", "ds", "glm"):
        src = (Path(__file__).parent / (name + ".py.in")).read_text()
        for k, v in configuration[name].items():
            if type(v) is not str or repr(v)[1:-1] != v or "'" in v or '"' in v:
                raise ValueError("invalid deployment constant")
            marker = "__" + k.upper() + "__"
            if marker not in src:
                raise ValueError("unknown field")
            src = src.replace(marker, v)
        if "__SITE_" in src:
            raise ValueError("missing deployment constant")
        compile(src, name + ".py", "exec")
        with (dest / (name + ".py")).open("x") as f:
            f.write(src)
