import json
from datetime import date

from fastapi import FastAPI, HTTPException

from sqm.pipeline import root_directory

app = FastAPI(title="Search Quality Monitoring")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/reports")
def reports():
    return sorted(path.stem for path in (root_directory() / "reports").glob("????-??-??.json"))


@app.get("/reports/{day}")
def report(day: date):
    path = root_directory() / "reports" / f"{day.isoformat()}.json"
    try:
        return json.loads(path.read_text())
    except FileNotFoundError as exc:
        raise HTTPException(404, "Report not found") from exc
