#!/usr/bin/env python3
"""
Setup DuckDB database for Superset with data from MinIO.
This creates a persistent DuckDB file that Superset can query.
"""

import duckdb
import os

def setup_superset_database():
    """Create DuckDB database with football data from MinIO."""
    
    # Create DuckDB file
    db_path = "/tmp/football_analytics.db"
    
    print(f"Creating DuckDB database at {db_path}...")
    con = duckdb.connect(db_path)
    
    # Install and load httpfs extension
    print("Installing httpfs extension...")
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")
    
    # Configure S3 settings for MinIO
    print("Configuring MinIO S3 connection...")
    con.execute("SET s3_endpoint='minio:9000';")
    con.execute("SET s3_access_key_id='admin';")
    con.execute("SET s3_secret_access_key='password123';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    
    # Create Premier League table
    print("\nCreating premier_league table...")
    con.execute("""
        CREATE TABLE IF NOT EXISTS premier_league AS 
        SELECT * FROM read_parquet(
            's3://warehouse/premier_league_matches/season=*/data.parquet', 
            hive_partitioning=true
        );
    """)
    
    pl_count = con.execute("SELECT COUNT(*) FROM premier_league").fetchone()[0]
    print(f"✓ Loaded {pl_count:,} Premier League matches")
    
    # Create La Liga table
    print("\nCreating la_liga table...")
    con.execute("""
        CREATE TABLE IF NOT EXISTS la_liga AS 
        SELECT * FROM read_parquet(
            's3://warehouse/la_liga_matches/season=*/data.parquet', 
            hive_partitioning=true
        );
    """)
    
    ll_count = con.execute("SELECT COUNT(*) FROM la_liga").fetchone()[0]
    print(f"✓ Loaded {ll_count:,} La Liga matches")
    
    # Create combined all_leagues table
    print("\nCreating all_leagues combined table...")
    con.execute("""
        CREATE TABLE IF NOT EXISTS all_leagues AS 
        SELECT * FROM premier_league
        UNION ALL
        SELECT * FROM la_liga;
    """)
    
    all_count = con.execute("SELECT COUNT(*) FROM all_leagues").fetchone()[0]
    print(f"✓ Combined {all_count:,} total matches from both leagues")
    
    # Show tables
    print("\n" + "="*70)
    print("Available tables:")
    tables = con.execute("SHOW TABLES;").fetchall()
    for table in tables:
        print(f"  - {table[0]}")
    
    # Show sample data
    print("\n" + "="*70)
    print("Sample Premier League data:")
    sample = con.execute("""
        SELECT season, Date, HomeTeam, FTHG, FTAG, AwayTeam 
        FROM premier_league 
        ORDER BY Date DESC 
        LIMIT 5
    """).fetchall()
    
    for row in sample:
        print(f"  {row[0]} | {row[1]} | {row[2]} {row[3]}-{row[4]} {row[5]}")
    
    print("\n" + "="*70)
    print(f"Database created successfully at: {db_path}")
    print("\nYou can now query this database in Superset!")
    print("="*70)
    
    con.close()

if __name__ == "__main__":
    setup_superset_database()
