"""Gunicorn / WSGI 入口：gunicorn -w 1 -k gthread --threads 8 wsgi:app"""
from app import create_app

app = create_app()
