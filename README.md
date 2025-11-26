# Pipeline: ingredients

Scope: Ingest ingredient-domain changes from Supabase Gold v3 into Neo4j v3 using a Python worker. This repo is self-contained (no shared code).

Supabase source tables: ingredients, nutrition_facts (ingredient), ingredient_allergens, ingredient_synonyms
Neo4j labels touched: Ingredient, IngredientNutritionValue, Allergen
Neo4j relationships touched: HAS_NUTRITION_VALUE, OF_NUTRIENT, CONTAINS_ALLERGEN

How it works
- Outbox-driven: worker polls `outbox_events` (aggregate_type='ingredient'), locks rows with `SKIP LOCKED`, and routes to the upsert.
- Upsert logic: reloads full aggregate (ingredient core + nutrition_facts + allergens + synonyms) and replaces nutrition/allergen edges idempotently.
- Deletes: if event op=DELETE and row is gone in Supabase, `DETACH DELETE` the Ingredient node; otherwise treat as upsert.

Run
- Install deps: `pip install -r requirements.txt`
- Configure env: copy `.env.example` → `.env` and fill Postgres/Neo4j credentials.
- Start worker: `python -m src.workers.runner`

Folders
- docs/: domain notes, Cypher patterns, event routing
- src/: config, adapters (supabase, neo4j, queue), domain models/services, pipelines (aggregate upserts), workers (runners), utils
- tests/: placeholder for unit/integration tests
- ops/: ops templates (docker/env/sample cron jobs)
