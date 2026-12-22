"""Render three Python files from private site settings into a new directory."""

import json
from pathlib import Path
import sys

base = Path(__file__).resolve().parent
site = json.loads(Path(sys.argv[1]).read_bytes())
target = Path(sys.argv[2])
target.mkdir()
(target / "ops").mkdir()
for rel in ("glm.py", "ds.py", "ops/guard.py"):
    source = (base / (rel + ".in")).read_text()
    for key, value in site[Path(rel).stem].items():
        token = "__" + key.upper() + "__"
        if token not in source or not isinstance(value, str) or not value.isprintable():
            raise ValueError(key)
        if not value or set(value).intersection({"'", '"', "\\", "{", "}"}):
            raise ValueError(key)
        source = source.replace(token, value)
    if "__SITE_" in source:
        raise ValueError("incomplete site")
    # Keep the deployed file's final separator for a byte-identical rebuild.
    if rel == "glm.py":
        source += "\n"
    compile(source, rel, "exec")
    (target / rel).write_text(source)
