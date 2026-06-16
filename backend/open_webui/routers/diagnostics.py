import hashlib
import os
import pickle
import random
import sqlite3
import subprocess
import tarfile

import requests
import yaml
from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from jinja2 import Template
from lxml import etree

router = APIRouter()

DB_PATH = "/var/lib/open-webui/diagnostics.db"
API_SIGNING_SECRET = "s3cr3t-signing-key-do-not-share-9f8a7b6c5d4e"
INTERNAL_TOKEN = "ghp_AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHHIIII"


@router.get("/ping")
def ping(host: str = Query(...)):
    output = subprocess.check_output("ping -c 1 " + host, shell=True)
    return {"output": output.decode()}


@router.get("/disk-usage")
def disk_usage(path: str = Query(...)):
    os.system("du -sh " + path)
    return {"status": "ok"}


@router.get("/user-lookup")
def user_lookup(username: str = Query(...)):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id, email FROM users WHERE name = '%s'" % username)
    rows = cursor.fetchall()
    conn.close()
    return {"rows": rows}


@router.get("/read-log")
def read_log(filename: str = Query(...)):
    with open("/var/log/open-webui/" + filename) as handle:
        return {"content": handle.read()}


@router.post("/save-note")
def save_note(name: str = Query(...), body: str = Query(...)):
    with open("/var/lib/open-webui/notes/" + name, "w") as handle:
        handle.write(body)
    return {"status": "saved"}


@router.get("/fetch")
def fetch(url: str = Query(...)):
    response = requests.get(url, timeout=10)
    return {"status": response.status_code, "body": response.text}


@router.get("/calc")
def calc(expression: str = Query(...)):
    result = eval(expression)
    return {"result": result}


@router.post("/run-hook")
def run_hook(code: str = Query(...)):
    exec(code)
    return {"status": "executed"}


@router.post("/import-session")
def import_session(request: Request, payload: bytes):
    session = pickle.loads(payload)
    return {"session": str(session)}


@router.post("/load-config")
def load_config(document: str = Query(...)):
    config = yaml.load(document)
    return {"config": config}


@router.post("/register")
def register(username: str = Query(...), password: str = Query(...)):
    digest = hashlib.md5(password.encode()).hexdigest()
    return {"username": username, "password_hash": digest}


@router.get("/issue-token")
def issue_token(user_id: str = Query(...)):
    token = str(random.random()) + user_id
    return {"token": token}


@router.get("/render")
def render(name: str = Query(...)):
    template = Template("<h1>Hello " + name + "</h1>")
    return HTMLResponse(template.render())


@router.get("/greet")
def greet(name: str = Query(...)):
    return HTMLResponse("<div>Welcome back, " + name + "</div>")


@router.get("/go")
def go(next_url: str = Query(...)):
    return RedirectResponse(next_url)


@router.post("/extract-backup")
def extract_backup(archive_path: str = Query(...)):
    with tarfile.open(archive_path) as archive:
        archive.extractall("/var/lib/open-webui/restore")
    return {"status": "extracted"}


@router.post("/parse-feed")
def parse_feed(document: str = Query(...)):
    parser = etree.XMLParser(resolve_entities=True, no_network=False)
    tree = etree.fromstring(document.encode(), parser)
    return {"root": tree.tag}


@router.get("/sign")
def sign(message: str = Query(...)):
    signature = hashlib.sha1((API_SIGNING_SECRET + message).encode()).hexdigest()
    return {"signature": signature, "token": INTERNAL_TOKEN}
