import csv
import glob
import io
import json
import os
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from demo_runner import DemoRunner

app = FastAPI(title="Maintenance Dashboard API")

os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

WORK_ORDERS_DIR = "Data/work_orders"
demo_runner = DemoRunner(work_orders_dir=WORK_ORDERS_DIR)


class DemoConfig(BaseModel):
    dataset: Literal["test_FD001.txt", "test_FD002.txt"] = "test_FD001.txt"
    rul_threshold: float = Field(default=60.0, ge=10.0, le=150.0)
    delay_seconds: float = Field(default=1.0, ge=0.1, le=10.0)
    batch_units: int = Field(default=3, ge=1, le=25)


class TicketStatusUpdate(BaseModel):
    status: Literal["OPEN", "ACKNOWLEDGED", "RESOLVED"]


def _load_all_tickets() -> list:
    tickets = []
    if os.path.exists(WORK_ORDERS_DIR):
        files = glob.glob(os.path.join(WORK_ORDERS_DIR, "*.json"))
        for file in files:
            try:
                with open(file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    tickets.append(data)
            except Exception as e:
                print(f"Error reading {file}: {e}")
                continue

    def get_timestamp(ticket):
        parts = ticket.get("ticket_id", "").split("-")
        if len(parts) >= 3:
            return parts[-1]
        return ""

    tickets.sort(key=get_timestamp, reverse=True)
    return tickets


@app.get("/", response_class=HTMLResponse)
async def read_root():
    """Serves the main dashboard HTML."""
    if not os.path.exists("static/index.html"):
        return "<h1>Error: static/index.html not found!</h1>"
    with open("static/index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.get("/health")
def health_check():
    """Health check endpoint."""
    return {"status": "ok"}


@app.get("/api/tickets")
def get_tickets():
    """Reads all JSON work orders from the data directory and returns them."""
    tickets = _load_all_tickets()
    return {"tickets": tickets, "total_count": len(tickets)}


@app.patch("/api/tickets/{ticket_id}")
def update_ticket_status(ticket_id: str, payload: TicketStatusUpdate):
    """Updates the status of a specific work order (OPEN, ACKNOWLEDGED, RESOLVED)."""
    if os.path.exists(WORK_ORDERS_DIR):
        for file in glob.glob(os.path.join(WORK_ORDERS_DIR, "*.json")):
            try:
                with open(file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("ticket_id") == ticket_id:
                    data["status"] = payload.status
                    with open(file, "w", encoding="utf-8") as f:
                        json.dump(data, f, indent=4)
                    return {"status": "success", "ticket": data}
            except Exception:
                continue
    raise HTTPException(status_code=404, detail=f"Ticket {ticket_id} not found")


@app.get("/api/tickets/export")
def export_tickets_csv():
    """Exports all work orders as a downloadable CSV report."""
    tickets = _load_all_tickets()
    buffer = io.StringIO()
    fieldnames = [
        "ticket_id",
        "priority",
        "unit_id",
        "failure_detected_at_cycle",
        "predicted_remaining_useful_life",
        "status",
        "action_required",
        "generated_by",
    ]
    writer = csv.DictWriter(buffer, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for ticket in tickets:
        writer.writerow(ticket)
    buffer.seek(0)
    return StreamingResponse(
        iter([buffer.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=fleet_work_orders.csv"},
    )


@app.delete("/api/clear")
def clear_tickets():
    """Stops any active demo stream and deletes all JSON work orders to reset the demo."""
    demo_runner.work_orders_dir = WORK_ORDERS_DIR
    demo_runner.reset()
    if os.path.exists(WORK_ORDERS_DIR):
        files = glob.glob(os.path.join(WORK_ORDERS_DIR, "*.json"))
        for file in files:
            try:
                os.remove(file)
            except Exception as e:
                print(f"Error deleting {file}: {e}")
    return {"status": "success", "message": "All tickets cleared."}


@app.get("/api/demo/status")
def get_demo_status():
    """Returns current live demo playback state and recent agent events."""
    return demo_runner.status()


@app.post("/api/demo/start")
def start_demo(config: Optional[DemoConfig] = None):
    """Starts or resumes the interactive live XGBoost demo stream."""
    cfg = config or DemoConfig()
    demo_runner.work_orders_dir = WORK_ORDERS_DIR
    try:
        return demo_runner.start(
            dataset=cfg.dataset,
            rul_threshold=cfg.rul_threshold,
            delay_seconds=cfg.delay_seconds,
            batch_units=cfg.batch_units,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/api/demo/stop")
def stop_demo():
    """Pauses the interactive live demo stream."""
    return demo_runner.stop()


@app.post("/api/demo/step")
def step_demo(config: Optional[DemoConfig] = None):
    """Processes one batch of engines for step-by-step live walkthroughs."""
    cfg = config or DemoConfig()
    demo_runner.work_orders_dir = WORK_ORDERS_DIR
    try:
        return demo_runner.step(
            dataset=cfg.dataset,
            rul_threshold=cfg.rul_threshold,
            batch_units=cfg.batch_units,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("dashboard_api:app", host="127.0.0.1", port=8000, reload=True)
