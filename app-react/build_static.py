"""Post-build step: bake frontend/dist/* into backend/_static.py.

Run after `bun run build` in the frontend/ directory:
    python build_static.py

This creates backend/_static.py with INDEX_HTML containing the full
React SPA inlined (CSS + JS). The Databricks Apps runtime reliably
imports .py files but may not preserve static assets like .js / .css.
"""

import base64
import gzip
from pathlib import Path

DIST = Path(__file__).parent / "frontend" / "dist"
OUT = Path(__file__).parent / "backend" / "_static.py"


def main():
    index = (DIST / "index.html").read_text()
    css = (DIST / "assets").glob("*.css")
    js = (DIST / "assets").glob("*.js")

    css_content = "\n".join(f.read_text() for f in sorted(css))
    js_content = "\n".join(f.read_text() for f in sorted(js))

    html = f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>Source Onboarding</title>
    <style>{css_content}</style>
  </head>
  <body>
    <div id="root"></div>
    <script type="module">{js_content}</script>
  </body>
</html>"""

    compressed = gzip.compress(html.encode())
    b64 = base64.b64encode(compressed).decode()

    OUT.write_text(
        '"""Auto-generated: run build_static.py after frontend build."""\n'
        "import base64, gzip\n\n"
        f'_B64 = "{b64}"\n\n'
        "INDEX_HTML: str = gzip.decompress(base64.b64decode(_B64)).decode()\n"
    )

    print(f"Wrote {OUT} ({len(b64)} chars base64, {len(compressed)} bytes gzipped)")
    print(f"Original HTML: {len(html)} bytes")


if __name__ == "__main__":
    main()
