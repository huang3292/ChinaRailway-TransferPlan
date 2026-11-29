import sys
from pathlib import Path

_SOURCE_ROOT = Path(__file__).resolve().parent.parent


def resource_root() -> Path:
    """打包资源根目录；onefile 运行时位于 PyInstaller 临时解压目录。"""
    return Path(getattr(sys, "_MEIPASS", _SOURCE_ROOT))


def app_root() -> Path:
    """可写程序根目录；冻结运行时必须取 EXE 旁边，不能取临时解压目录。"""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return _SOURCE_ROOT


def data_dir() -> Path:
    return app_root() / "data"


def resource_path(*parts: str) -> Path:
    return resource_root().joinpath(*parts)
