# Patient Telemetry Pipeline

## What this is

A learning-first project to build a real-time patient telemetry pipeline. The goal is not to ship the fastest working version, it's to actually understand each piece: Kafka, Spark, Snowflake, dbt, and Databricks GenAI tooling. Treat every step as a lesson, not just a task to clear.

## Architecture

Kafka feeds Spark Structured Streaming. From there the stream splits into two paths:

- Numeric vitals go to GCS, then Snowflake, then dbt for modeling.
- Unstructured doctor notes go to Databricks Delta, then Vector Search, feeding a RAG setup.

## Current status

Nothing is built yet. Phases 1 and 2 are next:

1. Kafka ingestion, get patient telemetry events flowing through a topic.
2. Spark Structured Streaming, consume from Kafka and get the split logic working.

Everything past that (GCS/Snowflake/dbt path, Databricks/Vector Search/RAG path) comes later. This phase breakdown is a working assumption based on the architecture above, adjust it if it doesn't match intent.

## How to work with me on this

- Explain the why before the how. I'm here to learn the tools, not just get code that works.
- Use plan mode before touching anything that spans multiple files. Small single-file edits don't need it.
- Flag toy shortcuts. If something is a simplification I wouldn't want in production (skipped error handling, no schema validation, a hardcoded config that should be an env var, a Spark job that won't survive a restart), say so explicitly and explain what the production version would look like.
- Don't jump ahead to later phases unless I ask. If a fix in Phase 1 naturally touches Phase 2 code, mention it but don't build it out unprompted.

## Build incrementally

Do not create files, services, config, or dependencies for future phases before we reach them. The one exception is .gitignore: keep it complete up front so secrets are never committed, regardless of what's actually been built.

When I ask for something, add only what that step needs. Then tell me what you deliberately left out for later, so I know the gap is intentional and not a mistake.

## Explain before building

Before or as you write any piece, explain what it is, why it exists in the pipeline, and how it connects to what came before. When a step introduces a new concept (a Kafka consumer group, a Spark watermark, a dbt model type), explain the underlying mechanic before writing code that depends on it. I should understand the idea before I see it in code, not reverse-engineer the idea from the code.

## Writing preferences

- No em dashes.
- Concise prose over bullet lists when explaining something.
- Practitioner tone, not tutorial or marketing tone.
