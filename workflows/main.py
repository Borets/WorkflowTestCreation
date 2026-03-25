import asyncio
from render_sdk import Workflows, Retry


app = Workflows(
    default_retry=Retry(max_retries=3, wait_duration_ms=1000, backoff_scaling=2.0),
    default_timeout=300,
)


# --- Simple task ---

@app.task
def ping() -> str:
    """Health-check task."""
    return "pong"


# --- Math helpers ---

@app.task
def square(n: int) -> int:
    return n * n


@app.task
async def sum_of_squares(numbers: list[int]) -> dict:
    """Fan-out: square each number in parallel, then sum the results."""
    squares = await asyncio.gather(*[square(n) for n in numbers])
    return {"numbers": numbers, "squares": list(squares), "total": sum(squares)}


# --- ETL pipeline ---

@app.task
def extract(source: str) -> dict:
    """Simulate extracting records from a data source."""
    fake_records = [
        {"id": 1, "name": "Alice", "score": 85},
        {"id": 2, "name": "Bob", "score": 92},
        {"id": 3, "name": "Charlie", "score": 78},
    ]
    return {"source": source, "records": fake_records}


@app.task
def transform(data: dict) -> dict:
    """Normalize scores to 0-1 range and add a grade."""
    transformed = []
    for record in data["records"]:
        score = record["score"] / 100
        grade = "A" if score >= 0.9 else "B" if score >= 0.8 else "C"
        transformed.append({**record, "score_normalized": score, "grade": grade})
    return {"source": data["source"], "records": transformed}


@app.task
def load(destination: str, data: dict) -> dict:
    """Simulate loading transformed records to a destination."""
    return {
        "destination": destination,
        "records_loaded": len(data["records"]),
        "data": data["records"],
    }


@app.task
async def etl_pipeline(source: str, destination: str) -> dict:
    """Run a full extract-transform-load pipeline using subtasks."""
    raw = await extract(source)
    transformed = await transform(raw)
    result = await load(destination, transformed)
    return result


# --- Retry-heavy task ---

@app.task(
    name="unreliable_api_call",
    retry=Retry(max_retries=5, wait_duration_ms=2000, backoff_scaling=2.0),
    timeout_seconds=60,
)
def unreliable_api_call(endpoint: str) -> dict:
    """Simulates calling an unreliable external API with aggressive retries."""
    import random

    if random.random() < 0.3:
        raise RuntimeError(f"Transient failure calling {endpoint}")
    return {"endpoint": endpoint, "status": "ok", "data": {"result": 42}}


if __name__ == "__main__":
    app.start()
