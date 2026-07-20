Hi There!!!

## Running the producer

The producer simulates ICU patient monitors and streams readings to Kafka. It's managed with `uv`, no manual venv activation needed.

From the `producer` directory:

```
uv run producer.py
```

The first run creates `.venv` and installs dependencies automatically from `pyproject.toml` and `uv.lock`. Press Ctrl-C to stop.

Make sure the Kafka broker is up first (`docker compose up` from the `docker` directory).
