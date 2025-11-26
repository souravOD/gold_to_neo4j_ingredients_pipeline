from typing import Dict, List, Optional

from neo4j import Transaction

from src.adapters.neo4j.client import Neo4jClient
from src.adapters.supabase import db as pg
from src.config.settings import Settings
from src.domain.models.events import OutboxEvent
from src.utils.logging import configure_logging


class IngredientPipeline:
    """Upserts Ingredient aggregates (ingredient + nutrition + allergens + synonyms) into Neo4j."""

    def __init__(self, settings: Settings, pg_pool: pg.PostgresPool, neo4j: Neo4jClient):
        self.settings = settings
        self.pg_pool = pg_pool
        self.neo4j = neo4j
        self.log = configure_logging("ingredient_pipeline")

    # ===================== DATA LOADERS =====================
    def load_ingredient(self, conn, ingredient_id: str) -> Optional[Dict]:
        sql = """
        SELECT id, name, common_names, ingredient_type, category, description, source_type,
               usda_fdc_id, is_allergen, is_additive, regulatory_status,
               calories, total_fat_g, saturated_fat_g, trans_fat_g, cholesterol_mg,
               sodium_mg, total_carbs_g, dietary_fiber_g, total_sugars_g, protein_g,
               polyunsaturated_fat_g, monounsaturated_fat_g,
               vitamin_a_mcg, vitamin_c_mg, vitamin_d_mcg, vitamin_e_mg, vitamin_k_mcg,
               calcium_mg, iron_mg, magnesium_mg, potassium_mg,
               created_at, updated_at
        FROM ingredients
        WHERE id = %s;
        """
        return pg.fetch_one(conn, sql, (ingredient_id,))

    def load_nutrition_facts(self, conn, ingredient_id: str) -> List[Dict]:
        sql = """
        SELECT nf.id, nf.nutrient_id, nf.amount, nf.unit, nf.per_amount, nf.per_amount_grams,
               nf.percent_daily_value, nf.data_source, nf.confidence_score, nf.measurement_date
        FROM nutrition_facts nf
        WHERE nf.entity_type = 'ingredient' AND nf.entity_id = %s;
        """
        return pg.fetch_all(conn, sql, (ingredient_id,))

    def load_allergens(self, conn, ingredient_id: str) -> List[Dict]:
        sql = """
        SELECT ia.allergen_id AS id, a.name, a.code, ia.threshold_ppm, ia.cross_reactivity
        FROM ingredient_allergens ia
        JOIN allergens a ON a.id = ia.allergen_id
        WHERE ia.ingredient_id = %s;
        """
        return pg.fetch_all(conn, sql, (ingredient_id,))

    def load_synonyms(self, conn, ingredient_id: str) -> List[str]:
        sql = """
        SELECT synonym
        FROM ingredient_synonyms
        WHERE canonical_ingredient_id = %s;
        """
        rows = pg.fetch_all(conn, sql, (ingredient_id,))
        return [r["synonym"] for r in rows] if rows else []

    # ===================== CYPHER =====================
    def _upsert_cypher(self) -> str:
        """Cypher script to replace nutrition + allergen relationships idempotently."""
        return """
        MERGE (i:Ingredient {id: $ingredient.id})
        SET i.name = $ingredient.name,
            i.common_names = $ingredient.common_names,
            i.ingredient_type = $ingredient.ingredient_type,
            i.category = $ingredient.category,
            i.description = $ingredient.description,
            i.source_type = $ingredient.source_type,
            i.usda_fdc_id = $ingredient.usda_fdc_id,
            i.is_allergen = $ingredient.is_allergen,
            i.is_additive = $ingredient.is_additive,
            i.regulatory_status = $ingredient.regulatory_status,
            i.calories = $ingredient.calories,
            i.total_fat_g = $ingredient.total_fat_g,
            i.saturated_fat_g = $ingredient.saturated_fat_g,
            i.trans_fat_g = $ingredient.trans_fat_g,
            i.cholesterol_mg = $ingredient.cholesterol_mg,
            i.sodium_mg = $ingredient.sodium_mg,
            i.total_carbs_g = $ingredient.total_carbs_g,
            i.dietary_fiber_g = $ingredient.dietary_fiber_g,
            i.total_sugars_g = $ingredient.total_sugars_g,
            i.protein_g = $ingredient.protein_g,
            i.polyunsaturated_fat_g = $ingredient.polyunsaturated_fat_g,
            i.monounsaturated_fat_g = $ingredient.monounsaturated_fat_g,
            i.vitamin_a_mcg = $ingredient.vitamin_a_mcg,
            i.vitamin_c_mg = $ingredient.vitamin_c_mg,
            i.vitamin_d_mcg = $ingredient.vitamin_d_mcg,
            i.vitamin_e_mg = $ingredient.vitamin_e_mg,
            i.vitamin_k_mcg = $ingredient.vitamin_k_mcg,
            i.calcium_mg = $ingredient.calcium_mg,
            i.iron_mg = $ingredient.iron_mg,
            i.magnesium_mg = $ingredient.magnesium_mg,
            i.potassium_mg = $ingredient.potassium_mg,
            i.synonyms = $synonyms,
            i.updated_at = datetime($ingredient.updated_at),
            i.created_at = datetime($ingredient.created_at)

        // Clear old nutrition values and rebuild
        WITH i
        OPTIONAL MATCH (i)-[oldRel:HAS_NUTRITION_VALUE]->(oldNv:IngredientNutritionValue)
        DELETE oldRel, oldNv;

        WITH i, $nutrition_facts AS facts
        UNWIND facts AS nf
          MATCH (nd:NutrientDefinition {id: nf.nutrient_id})
          MERGE (nv:IngredientNutritionValue {id: nf.id})
          SET nv.amount = nf.amount,
              nv.unit = nf.unit,
              nv.per_amount = nf.per_amount,
              nv.per_amount_grams = nf.per_amount_grams,
              nv.percent_daily_value = nf.percent_daily_value,
              nv.data_source = nf.data_source,
              nv.confidence_score = nf.confidence_score,
              nv.measurement_date = nf.measurement_date
          MERGE (i)-[:HAS_NUTRITION_VALUE]->(nv)
          MERGE (nv)-[:OF_NUTRIENT]->(nd);

        // Replace allergen edges
        WITH i, $allergens AS allergens
        OPTIONAL MATCH (i)-[oldAllergen:CONTAINS_ALLERGEN]->(:Allergen)
        DELETE oldAllergen;
        UNWIND allergens AS a
          MERGE (al:Allergen {id: a.id})
          SET al.name = coalesce(a.name, al.name),
              al.code = coalesce(a.code, al.code)
          MERGE (i)-[rel:CONTAINS_ALLERGEN]->(al)
          SET rel.threshold_ppm = a.threshold_ppm,
              rel.cross_reactivity = a.cross_reactivity;
        """

    # ===================== OPERATIONS =====================
    def _delete_cypher(self) -> str:
        return "MATCH (i:Ingredient {id: $id}) DETACH DELETE i;"

    def handle_event(self, event: OutboxEvent) -> None:
        with self.pg_pool.connection() as conn:
            ingredient = self.load_ingredient(conn, event.aggregate_id)

        if ingredient is None:
            if event.op.upper() == "DELETE":
                self.log.info("Deleting ingredient from graph", extra={"id": event.aggregate_id})
                self.neo4j.write(self._delete_cypher(), {"id": event.aggregate_id})
            else:
                self.log.warning(
                    "Ingredient missing in Supabase; skipping upsert",
                    extra={"id": event.aggregate_id, "op": event.op},
                )
            return

        with self.pg_pool.connection() as conn:
            nutrition = self.load_nutrition_facts(conn, event.aggregate_id)
            allergens = self.load_allergens(conn, event.aggregate_id)
            synonyms = self.load_synonyms(conn, event.aggregate_id)

        params = {
            "ingredient": ingredient,
            "nutrition_facts": nutrition,
            "allergens": allergens,
            "synonyms": synonyms,
        }
        self.neo4j.write(self._upsert_cypher(), params)
        self.log.info(
            "Upserted ingredient aggregate",
            extra={"id": event.aggregate_id, "nutrition_values": len(nutrition), "allergens": len(allergens)},
        )
