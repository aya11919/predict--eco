"""Publie Gold analytique dans une nouvelle table PostgreSQL."""
import os
from uuid import uuid4

from pyspark.sql import SparkSession

URL = "jdbc:postgresql://olist-postgres:5432/olist_analytics"
TABLE = "olist_decision_v1"


def main():
    spark = (SparkSession.builder.appName("Olist-Decision-Serving")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    props = {"user": "olist", "password": os.environ["OLIST_DB_PASSWORD"],
             "driver": "org.postgresql.Driver"}
    try:
        data = spark.read.format("delta").load("/opt/project/data/lakehouse/gold/decision_v1")
        jp = spark._jvm.java.util.Properties()
        jp.setProperty("user", props["user"])
        jp.setProperty("password", props["password"])
        conn = spark._jvm.org.postgresql.Driver().connect(URL, jp)
        try:
            stmt = conn.createStatement()
            rs = stmt.executeQuery(f"SELECT to_regclass('public.{TABLE}') IS NOT NULL")
            rs.next()
            exists = rs.getBoolean(1)
            rs.close()
            stmt.close()
            if exists:
                print(f"Table {TABLE} existante conservée")
                # Les vues sont vérifiées même si la table existe déjà.
        finally:
            conn.close()
        if not exists:
            stage = "olist_decision_stage_" + uuid4().hex
            data.coalesce(1).write.jdbc(URL, stage, mode="errorifexists", properties=props)
            conn = spark._jvm.org.postgresql.Driver().connect(URL, jp)
            try:
                conn.setAutoCommit(False)
                stmt = conn.createStatement()
                try:
                    stmt.execute(f"CREATE TABLE {TABLE} AS SELECT * FROM {stage}")
                    stmt.execute(f"DROP TABLE {stage}")
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    stmt.close()
            finally:
                conn.close()

        # Vues dédiées aux graphiques, pour éviter de sommer des dimensions différentes.
        conn = spark._jvm.org.postgresql.Driver().connect(URL, jp)
        try:
            stmt = conn.createStatement()
            try:
                for dimension in ("global", "categorie", "paiement", "risque_test"):
                    stmt.execute(f"CREATE OR REPLACE VIEW olist_decision_{dimension}_v1 AS "
                                 f"SELECT * FROM {TABLE} WHERE dimension = '{dimension}'")
                stmt.execute(f"""CREATE OR REPLACE VIEW olist_decision_statut_v1 AS
                  SELECT period_date, 'annulée' AS order_status, cancelled_count AS order_count,
                         cancelled_amount FROM {TABLE} WHERE dimension = 'global'
                  UNION ALL
                  SELECT period_date, 'livrée', non_cancelled_count, 0.0
                  FROM {TABLE} WHERE dimension = 'global'""")
            finally:
                stmt.close()
        finally:
            conn.close()
        print(f"Table {TABLE} publiée")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
