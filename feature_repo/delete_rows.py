# delete_rows.py
import psycopg2

conn = psycopg2.connect("postgresql://feast:feast123@localhost:5432/featurestore")
cur = conn.cursor()

cur.execute(
    "DELETE FROM on_demand_feature_views WHERE project_id = %s",
    ("ml_feature_store",)
)

print("Deleted rows:", cur.rowcount)

conn.commit()
cur.close()
conn.close()