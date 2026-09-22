import os
import json
import glob
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse

app = FastAPI(title="Maintenance Dashboard API")

# Ensure static directory exists
os.makedirs("static", exist_ok=True)
# Mount the static directory so FastAPI can serve JS, CSS, and Images if needed
app.mount("/static", StaticFiles(directory="static"), name="static")

WORK_ORDERS_DIR = "Data/work_orders"

@app.get("/", response_class=HTMLResponse)
async def read_root():
    """Serves the main dashboard HTML."""
    if not os.path.exists("static/index.html"):
        return "<h1>Error: static/index.html not found!</h1>"
    with open("static/index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.get("/api/tickets")
def get_tickets():
    """Reads all JSON work orders from the data directory and returns them."""
    tickets = []
    if os.path.exists(WORK_ORDERS_DIR):
        files = glob.glob(os.path.join(WORK_ORDERS_DIR, "*.json"))
        for file in files:
            try:
                with open(file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    tickets.append(data)
            except Exception as e:
                print(f"Error reading {file}: {e}")
                continue
                
    # Extract timestamp from ticket_id (e.g., WO-U253-20260922_141325 -> 20260922_141325)
    def get_timestamp(ticket):
        parts = ticket.get('ticket_id', '').split('-')
        if len(parts) >= 3:
            return parts[-1]
        return ""
        
    # Sort tickets so the newest ones are at the top (LIFO)
    tickets.sort(key=get_timestamp, reverse=True)
    return {"tickets": tickets, "total_count": len(tickets)}

@app.delete("/api/clear")
def clear_tickets():
    """Deletes all JSON work orders to reset the demo."""
    if os.path.exists(WORK_ORDERS_DIR):
        files = glob.glob(os.path.join(WORK_ORDERS_DIR, "*.json"))
        for file in files:
            try:
                os.remove(file)
            except Exception as e:
                print(f"Error deleting {file}: {e}")
    return {"status": "success", "message": "All tickets cleared."}

if __name__ == "__main__":
    import uvicorn
    # Start the server on port 8000
    uvicorn.run("dashboard_api:app", host="127.0.0.1", port=8000, reload=True)
