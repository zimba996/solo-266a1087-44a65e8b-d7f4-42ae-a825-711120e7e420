"""本地直接运行：python run.py （开发服务器，多线程）。

生产/容器入口见 wsgi.py（gunicorn）。
"""
from app import create_app

app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True, debug=False)
