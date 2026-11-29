12306 智能中转 · Termux 一键部署

分支说明：
- 本目录是独立的安卓 Termux 分支，不属于 Windows 主干发布流程。
- resources/ 保存完整可运行快照，dist/ 保存 ZIP，均不会写回主干 dist/。
- 需要更新快照时，在项目根目录运行：python branches/android-termux/build.py

准备：
1. 安装 Termux。
2. 把 12306智能中转-Termux.zip 放到手机家目录（$HOME）。

启动：
cd ~
unzip 12306智能中转-Termux.zip
cd 12306智能中转-Termux
bash 启动.sh

说明：
- 首次运行若没有 Python 3.10+，脚本会自动执行 pkg install python。
- 不运行 pip install，也不需要 FastAPI、uvicorn、requests。
- 启动后打开脚本打印的 http://127.0.0.1:端口/。
- 默认从 3000–3019 自动选择空闲端口。
- 数据保存在本目录的 data/rail.db，不需要存储权限。
- 按 Ctrl+C 停止服务。

可选数据库包：
把数据包中的 rail.db 解压到本目录的 data/ 下，再运行 bash 启动.sh。
