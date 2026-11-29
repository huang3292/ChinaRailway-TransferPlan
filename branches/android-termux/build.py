import shutil
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

BRANCH = Path(__file__).resolve().parent
ROOT = BRANCH.parent.parent
PACKAGE_DIR = "12306智能中转-Termux"
STAGE = BRANCH / "resources" / PACKAGE_DIR
DIST = BRANCH / "dist"
OUT = DIST / f"{PACKAGE_DIR}.zip"


def clean_stage() -> None:
    # WHY: 快照可能被直接运行并生成数据库/缓存；发布包必须只含程序，不能夹带本地数据。
    shutil.rmtree(STAGE / "data", ignore_errors=True)
    for path in STAGE.rglob("__pycache__"):
        shutil.rmtree(path, ignore_errors=True)
    for path in STAGE.rglob("*.pyc"):
        path.unlink(missing_ok=True)


def include_file(path: Path) -> bool:
    rel = path.relative_to(STAGE)
    return (
        rel.parts
        and rel.parts[0] != "data"
        and "__pycache__" not in rel.parts
        and path.suffix != ".pyc"
        and not path.name.endswith((".tmp", ".log"))
    )


def main() -> None:
    STAGE.mkdir(parents=True, exist_ok=True)
    DIST.mkdir(exist_ok=True)
    clean_stage()
    (STAGE / "app").mkdir(exist_ok=True)
    for path in sorted((ROOT / "app").glob("*.py")):
        shutil.copy2(path, STAGE / "app" / path.name)
    shutil.copytree(ROOT / "static", STAGE / "static", dirs_exist_ok=True)
    script = (BRANCH / "start.sh").read_text(encoding="utf-8").replace("\r\n", "\n")
    with (STAGE / "启动.sh").open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(script)
    shutil.copy2(BRANCH / "README.txt", STAGE / "README.txt")

    with ZipFile(OUT, "w", compression=ZIP_DEFLATED, compresslevel=9) as zf:
        for path in sorted(p for p in STAGE.rglob("*") if p.is_file() and include_file(p)):
            zf.write(path, path.relative_to(STAGE.parent).as_posix())
    print(f"{OUT} ({OUT.stat().st_size / 1024:.1f} KiB)")


if __name__ == "__main__":
    main()
