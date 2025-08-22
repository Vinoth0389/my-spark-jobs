#!/usr/bin/env python3
"""
PySpark ↔ PostgreSQL JDBC demo
- Writes a tiny DataFrame to a target table
- Reads it back and prints a few rows

Usage example (WSL2):
  WIN_IP=$(ip route | awk '/default/ {print $3; exit}')
  spark-submit \
    --packages org.postgresql:postgresql:42.7.3 \
    /mnt/data/pg_demo_submit.py \
    --host $WIN_IP --port 5432 \
    --db Vino --user vino --password 'Vino@123' \
    --table public.people --mode overwrite
"""

import argparse
import sys
from pyspark.sql import SparkSession


host="172.26.32.1"
port="5432"
db="Vino"
user="vino"
password="Vino@123"
table="public.people"
mode="append"



def main():
  

    spark = (SparkSession.builder
             .appName("PgJDBCDemo")
             # Uncomment next line if you put the JAR locally instead of using --packages
             # .config("spark.jars", "/path/to/postgresql-42.7.3.jar")
             .getOrCreate())

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"
    props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }

    # Create a tiny DataFrame
    data = [("Vinoth", 36), ("Vishnu", 33), ("Mithun", 37)]
    df = spark.createDataFrame(data, ["name", "age"])

    print(f"\n>>> Writing {df.count()} rows to {table} on {jdbc_url} with mode={mode} ...")
    (df.write
       .format("jdbc")
       .option("url", jdbc_url)
       .option("dbtable", table)
       .option("user", user)
       .option("password", password)
       .option("driver", "org.postgresql.Driver")
       .mode(mode)
       .save())

    print(">>> Write complete. Reading back...")
    out = (spark.read
           .format("jdbc")
           .option("url", jdbc_url)
           .option("dbtable",table)
           .option("user", user)
           .option("password", password)
           .option("driver", "org.postgresql.Driver")
           .load())

    print(f">>> Row count in {table}: {out.count()}")
    #out.show(show, truncate=False)

    spark.stop()
    print(">>> Done.")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("ERROR:", e, file=sys.stderr)
        sys.exit(1)
