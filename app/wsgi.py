"""gunicorn / flask --app 入口。"""

from .web import create_app

app = create_app()

if __name__ == "__main__":
    # 单进程、单线程：保证同一时刻只有一次核对，便于满足内存约束
    app.run(host="0.0.0.0", port=8000, threaded=False, processes=1)
