import os
import sys

from PyInstaller.utils.hooks import collect_submodules

ROOT = os.path.abspath(os.path.join(SPECPATH, ".."))
BACKEND = os.path.join(ROOT, "backend")
FRONTEND_DIST = os.environ.get("ICEGRAPH_FRONTEND_DIST", os.path.join(ROOT, "frontend", "dist"))
ICON = os.path.join(ROOT, "images", "icegraph.png")
VERSION = os.environ.get("ICEGRAPH_VERSION", "0.0.0").removeprefix("v")
EXCLUDED_DATA_PREFIXES = (os.path.join("pyspark", "jars"), os.path.join("pyspark", "examples"))

sys.path.insert(0, BACKEND)

hidden_imports = (
    collect_submodules("backends")
    + collect_submodules("desktop")
    + collect_submodules("pyiceberg.catalog")
    + collect_submodules("pyiceberg.io")
    + collect_submodules("pyspark.sql.connect")
)

analysis = Analysis(
    [os.path.join(BACKEND, "icegraph_desktop.py")],
    pathex=[BACKEND],
    datas=[(FRONTEND_DIST, "static")],
    hiddenimports=hidden_imports,
    noarchive=False,
)
analysis.datas = [entry for entry in analysis.datas if not entry[0].startswith(EXCLUDED_DATA_PREFIXES)]

pyz = PYZ(analysis.pure)

executable = EXE(
    pyz,
    analysis.scripts,
    [],
    exclude_binaries=True,
    name="IceGraph",
    console=False,
    icon=ICON,
)

collected = COLLECT(executable, analysis.binaries, analysis.datas, name="IceGraph")

if sys.platform == "darwin":
    app = BUNDLE(
        collected,
        name="IceGraph.app",
        icon=ICON,
        bundle_identifier="io.github.yanivzalach.icegraph",
        version=VERSION,
        info_plist={"LSUIElement": True, "CFBundleShortVersionString": VERSION},
    )
