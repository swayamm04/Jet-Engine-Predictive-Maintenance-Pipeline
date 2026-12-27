import os
import time
import datetime

# Configuration
INPUT_FILE = "Data/raw/NASA/test_FD002.txt"
STREAM_DIR = "Data/raw/streaming_input"
BATCH_SIZE = 500  # Number of rows per batch
DELAY_SECONDS = 5  # Time to wait between sending batches

def simulate_stream():
    """
    Simulates a continuous data stream by reading a static dataset and 
    writing chunks of it as new files into a streaming directory.
    """
    if not os.path.exists(INPUT_FILE):
        print(f"Error: Input file {INPUT_FILE} not found.")
        return

    os.makedirs(STREAM_DIR, exist_ok=True)
    
    # Read all lines from the dataset
    with open(INPUT_FILE, 'r') as f:
        lines = f.readlines()
        
    print(f"Loaded {len(lines)} rows from {INPUT_FILE}.")
    print(f"Starting continuous simulation:")
    print(f"  - Batch Size: {BATCH_SIZE} rows")
    print(f"  - Interval:   {DELAY_SECONDS} seconds")
    print("-" * 50)

    total_sent = 0
    # Iterates through the file exactly once.
    while total_sent < len(lines):
        batch = lines[total_sent : total_sent + BATCH_SIZE]
        
        # Create a new file for this batch
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        batch_filename = f"batch_{timestamp}.txt"
        batch_filepath = os.path.join(STREAM_DIR, batch_filename)
        
        with open(batch_filepath, 'w') as f:
            f.writelines(batch)
            
        total_sent += len(batch)
        print(f"[{datetime.datetime.now().strftime('%H:%M:%S')}] Sent {len(batch)} rows to {batch_filename}. (Total: {total_sent}/{len(lines)})")
        
        if total_sent < len(lines):
            time.sleep(DELAY_SECONDS)
            
    print("Simulation complete! All data has been streamed.")

if __name__ == "__main__":
    simulate_stream()
