# Databricks notebook source
env = dbutils.widgets.get("env")
sql_file_regex = dbutils.widgets.get("sql_file_regex")

if env == "prod":
    variables = {"global_fdn_catalog_name": "glb_fdn_ds_nnbu", "sql_file_regex" : sql_file_regex}
else:
    variables = {"global_fdn_catalog_name": "glbfdn_qa_to_nnbu", "sql_file_regex" : sql_file_regex}


# COMMAND ----------

import os
from pyspark.sql import SparkSession

def run_sql_scripts(spark, sql_dir, variables):
    """Execute all .sql files in the given directory in sorted order.
    Handles multiple SQL statements separated by semicolons within each file.
    """
    sql_files = sorted(f for f in os.listdir(sql_dir) if f.endswith(sql_file_regex))

    if not sql_files:
        print(f"⚠️ No .sql files found in: {sql_dir}")
        return

    print(f"Found {len(sql_files)} SQL file(s) in: {sql_dir}")
    print("=" * 60)

    for file_idx, file in enumerate(sql_files, start=1):
        path = os.path.join(sql_dir, file)
        print(f"\n[{file_idx}/{len(sql_files)}] Processing file: {file}")
        print("-" * 60)

        with open(path, "r") as f:
            sql_content = f.read().strip()

        if not sql_content:
            print(f"⚠️ {file} is empty. Skipping.")
            continue

        # Replace $$global_fdn_catalog_name with the actual variable value
        for key, value in variables.items():
            sql_content = sql_content.replace(f"$${key}", value)

        # Split by semicolon and filter out empty statements
        raw_statements = sql_content.split(";")
        statements = [stmt.strip() for stmt in raw_statements if stmt.strip()]

        if not statements:
            print(f"⚠️ {file} contains no valid SQL statements. Skipping.")
            continue

        total_statements = len(statements)

        if total_statements > 1:
            print(f"📋 Script detected multiple SQL statements: {total_statements} statement(s) found.")
        else:
            print(f"📋 Script detected 1 SQL statement.")

        for stmt_idx, statement in enumerate(statements, start=1):
            print(f"   ▶ Running statement {stmt_idx} of {total_statements}...")
            try:
                spark.sql(statement)
                print(f"   ✅ Statement {stmt_idx} of {total_statements} executed successfully.")
            except Exception as e:
                print(f"   ❌ Statement {stmt_idx} of {total_statements} failed with error: {e}")
                raise

        print(f"✅ {file} — All {total_statements} statement(s) executed successfully.")

    print("\n" + "=" * 60)
    print("🎉 All SQL files processed.")



if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()

    try:
        base_dir = os.path.dirname(os.path.abspath(__file__))
    except NameError:
        base_dir = os.getcwd()

    # Correct deployed SQL directory
    sql_dir = os.path.join(base_dir, "sql_files")

    print(f"Base directory: {base_dir}")
    print(f"SQL directory: {sql_dir}")

    if not os.path.isdir(sql_dir):
        raise FileNotFoundError(
            f"SQL directory does not exist: {sql_dir}"
        )

    run_sql_scripts(spark, sql_dir, variables)
