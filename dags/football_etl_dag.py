from airflow.decorators import dag, task
from datetime import datetime, timedelta
import sys
import os
import glob
import re
import duckdb
import time
import urllib.request
import urllib.error
import io
import pandas as pd
import logging

sys.path.insert(0, '/opt/airflow/extract_scripts')
from process import LEAGUES, fetch_league_links

def setup_duckdb_with_s3():
    """Create DuckDB connection with S3/MinIO configuration."""
    con = duckdb.connect(':memory:')
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")
    con.execute("SET s3_endpoint='minio:9000';")
    con.execute("SET s3_access_key_id='admin';")
    con.execute("SET s3_secret_access_key='password123';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    return con


def extract_data():
    """Extract data from API and upload directly to MinIO raw bucket."""

    logging.info("EXTRACT PHASE - Fetching data from API → MinIO Staging")

    con = setup_duckdb_with_s3()
    
    BASE_URL = 'https://www.football-data.co.uk/'
    extraction_info = {}
    
    for league in LEAGUES:
        league_name = league['name']
        logging.info(f"\n📥 Extracting {league_name}...")
        
        try:
            fetch_league_links(league)
            
            files_uploaded = 0
            # Download each season and upload directly to MinIO
            for season_link in league['links']:
                try:
                    # Build full URL
                    full_url = BASE_URL + season_link
                    logging.info(f"  Downloading: {full_url}")
                    
                    response = urllib.request.urlopen(full_url, timeout=30)
                    csv_data = response.read()
                    
                    # Extract season and filename from URL (e.g., mmz4281/2425/E0.csv -> 2425_E0.csv)
                    path_parts = season_link.split('/')
                    season = path_parts[-2]  # e.g., "2425"
                    league_code = path_parts[-1].replace('.csv', '')  # e.g., "E0"
                    filename = f"{season}_{league_code}.csv"
                    
                    # Upload to MinIO raw bucket
                    s3_path = f"s3://raw/{league_name}/{filename}"
                    
                    # Write CSV data to MinIO using DuckDB
                    df = pd.read_csv(io.BytesIO(csv_data), encoding='latin1')
                    con.execute(f"COPY (SELECT * FROM df) TO '{s3_path}' (FORMAT CSV, HEADER true);")
                    
                    logging.info(f"  ✓ Uploaded to {s3_path}")
                    files_uploaded += 1
                    
                except Exception as e:
                    logging.error(f"  ✗ Error downloading {full_url}: {e}")
            
            extraction_info[league_name] = {
                'files': files_uploaded,
                's3_prefix': f"s3://raw/{league_name}/"
            }
            
            logging.info(f"✓ Uploaded {files_uploaded} season files for {league_name} to MinIO")
            
        except Exception as e:
            logging.error(f"✗ Error extracting {league_name}: {e}")
            extraction_info[league_name] = {'files': 0, 'error': str(e)}
    
    con.close()
    
    logging.info("EXTRACTION COMPLETE - All data in MinIO raw bucket")
    
    total_files = sum(info.get('files', 0) for info in extraction_info.values())
    logging.info(f"\nTotal files uploaded: {total_files}")
    
    for league_name, info in extraction_info.items():
        if 'error' not in info:
            logging.info(f"  - {league_name}: {info['files']} files → {info['s3_prefix']}")
    
    return extraction_info

def extract_season_from_filename(filename):
    """Extract season from filename like '2425_E0.csv' -> '2024-2025'."""
    match = re.search(r'(\d{2})(\d{2})_', filename)
    if match:
        year1 = match.group(1)
        year2 = match.group(2)
        full_year1 = f"20{year1}" if int(year1) <= 49 else f"19{year1}"
        full_year2 = f"20{year2}" if int(year2) <= 49 else f"19{year2}"
        return f"{full_year1}-{full_year2}"
    return None


def transform_league_data(league_name, input_dir, output_dir='/opt/airflow/transformed_data'):
    """Transform data for a single league with advanced analytics."""
    print(f"\n🔄 Transforming {league_name}...")
    
    csv_files = glob.glob(f"{input_dir}/*.csv")
    
    if not csv_files:
        print(f"⚠ No CSV files found for {league_name}")
        return None
    
    csv_files.sort()
    
    con = duckdb.connect(':memory:')
    
    seasons_data = []
    total_rows = 0
    
    for csv_file in csv_files:
        season = extract_season_from_filename(os.path.basename(csv_file))
        if not season:
            print(f"⚠ Could not extract season from {csv_file}, skipping")
            continue
        
        row_count = con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{csv_file}')").fetchone()[0]
        total_rows += row_count


def transform_league_data(league_name):
    """Transform data for a single league - read from MinIO raw bucket."""
    logging.info(f"\n🔄 Transforming {league_name} from MinIO staging...")
    
    # Set up DuckDB with S3 access
    con = setup_duckdb_with_s3()
    
    # List CSV files in MinIO raw bucket for this league
    s3_pattern = f"s3://raw/{league_name}/*.csv"
    
    try:
        # Get list of files
        csv_files_query = f"SELECT file FROM glob('{s3_pattern}')"
        csv_files = con.execute(csv_files_query).fetchall()
        
        if not csv_files:
            logging.warning(f"⚠ No CSV files found for {league_name} in MinIO")
            con.close()
            return None
        
        csv_files = sorted([f[0] for f in csv_files])
        logging.info(f"  Found {len(csv_files)} season files in MinIO")
        
    except Exception as e:
        logging.error(f"⚠ Error listing files from MinIO: {e}")
        con.close()
        return None
    
    seasons_data = []
    total_rows = 0
    
    for csv_file in csv_files:
        filename = csv_file.split('/')[-1]
        season = extract_season_from_filename(filename)
        
        if not season:
            logging.warning(f"  ⚠ Skipping {filename} - couldn't parse season")
            continue
        
        row_count = con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{csv_file}')").fetchone()[0]
        total_rows += row_count
        
        seasons_data.append({
            'file': csv_file,
            'season': season,
            'rows': row_count
        })
        
        logging.info(f"  ✓ {season}: {row_count} rows")
    
    if not seasons_data:
        logging.warning(f"  ⚠ No valid season data found")
        con.close()
        return None
    
    # Create unified dataset with season column and calculated metrics
    # Use UNION ALL BY NAME to handle different column sets across seasons
    union_parts = []
    for season_data in seasons_data:
        union_parts.append(f"""
            SELECT 
                '{season_data['season']}' as season,
                '{league_name}' as league,
                *,
                -- Goal Metrics
                CAST(FTHG AS INTEGER) - CAST(FTAG AS INTEGER) as goal_difference,
                CAST(FTHG AS INTEGER) + CAST(FTAG AS INTEGER) as total_goals,
                
                -- Shot Efficiency (Goals per Shot on Target)
                CASE 
                    WHEN CAST(HST AS DOUBLE) > 0 THEN CAST(FTHG AS DOUBLE) / CAST(HST AS DOUBLE) * 100
                    ELSE 0 
                END as home_shot_accuracy,
                CASE 
                    WHEN CAST(AST AS DOUBLE) > 0 THEN CAST(FTAG AS DOUBLE) / CAST(AST AS DOUBLE) * 100
                    ELSE 0 
                END as away_shot_accuracy,
                
                -- Shot Metrics
                CAST(HS AS INTEGER) + CAST("AS" AS INTEGER) as total_shots,
                CAST(HST AS INTEGER) + CAST(AST AS INTEGER) as total_shots_on_target,
                
                -- Disciplinary Metrics
                CAST(HY AS INTEGER) + CAST(AY AS INTEGER) as total_yellow_cards,
                CAST(HR AS INTEGER) + CAST(AR AS INTEGER) as total_red_cards,
                CAST(HY AS INTEGER) + CAST(AY AS INTEGER) + CAST(HR AS INTEGER) + CAST(AR AS INTEGER) as total_cards,
                
                -- Corner Metrics
                CAST(HC AS INTEGER) + CAST(AC AS INTEGER) as total_corners,
                
                -- Foul Metrics
                CAST(HF AS INTEGER) + CAST(AF AS INTEGER) as total_fouls,
                
                -- Game Intensity Score (shots + corners + fouls)
                CAST(HS AS INTEGER) + CAST("AS" AS INTEGER) + 
                CAST(HC AS INTEGER) + CAST(AC AS INTEGER) + 
                CAST(HF AS INTEGER) + CAST(AF AS INTEGER) as intensity_score,
                
                -- Home Advantage Indicators
                CASE WHEN FTR = 'H' THEN 1 ELSE 0 END as home_win,
                CASE WHEN FTR = 'A' THEN 1 ELSE 0 END as away_win,
                CASE WHEN FTR = 'D' THEN 1 ELSE 0 END as draw
                
            FROM read_csv_auto('{season_data['file']}')
        """)
    
    combined_query = " UNION ALL BY NAME ".join(union_parts)
    
    table_name = f"{league_name.replace('-', '_')}_transformed"
    con.execute(f"CREATE TABLE {table_name} AS {combined_query};")
    
    logging.info(f"\n  ✓ Combined {len(seasons_data)} seasons: {total_rows} total rows")
    
    schema = con.execute(f"DESCRIBE {table_name};").fetchall()
    
    # Write to MinIO warehouse
    logging.info(f"  ✓ Writing to MinIO warehouse...")
    
    iceberg_table_name = f"{league_name.replace('-', '_')}_matches"
    iceberg_table_path = f"s3://warehouse/{iceberg_table_name}"
    
    seasons_written = []
    for season_data in seasons_data:
        season = season_data['season']
        season_clean = season.replace('-', '_')
        partition_path = f"{iceberg_table_path}/season={season_clean}"
        
        row_count = con.execute(f"""
            SELECT COUNT(*) FROM {table_name} WHERE season = '{season}'
        """).fetchone()[0]
        
        con.execute(f"""
            COPY (
                SELECT * FROM {table_name} 
                WHERE season = '{season}'
            )
            TO '{partition_path}/data.parquet' (FORMAT PARQUET);
        """)
        
        seasons_written.append({
            'season': season,
            'rows': row_count,
            'path': partition_path
        })
        
        logging.info(f"  ✓ Partition season={season}: {row_count} rows → {partition_path}")
    
    verify_count = con.execute(f"""
        SELECT COUNT(*) 
        FROM read_parquet('{iceberg_table_path}/season=*/data.parquet', hive_partitioning=true)
    """).fetchone()[0]
    
    logging.info(f"  ✓ Verified: {verify_count:,} rows in MinIO warehouse")
    
    con.close()
    
    result = {
        'league': league_name,
        'table_name': iceberg_table_name,
        'table_path': iceberg_table_path,
        'seasons': len(seasons_data),
        'total_rows': total_rows,
        'schema_columns': len(schema),
        'season_list': [s['season'] for s in seasons_data],
        'partitions': seasons_written
    }
    
    return result


def transform_data(leagues=['premier-league', 'la-liga']):
    """Transform data for all leagues - read from MinIO staging and write to warehouse."""

    logging.info("TRANSFORM & LOAD PHASE - MinIO staging → warehouse")
    
    transform_results = {}
    
    for league_name in leagues:
        result = transform_league_data(league_name)
        
        if result:
            transform_results[league_name] = result
    
    logging.info("TRANSFORM & LOAD COMPLETE")
    
    total_rows = sum(r['total_rows'] for r in transform_results.values())
    total_seasons = sum(r['seasons'] for r in transform_results.values())
    
    logging.info(f"\nProcessed {len(transform_results)} leagues: {total_seasons} seasons, {total_rows:,} rows")
    
    for league, result in transform_results.items():
        logging.info(f"  ✓ {result['table_name']}: {result['total_rows']:,} rows in {len(result['partitions'])} partitions")
    
    return transform_results

@dag(
    dag_id='football_analytics_etl',
    description='ETL pipeline: API → MinIO staging → Transform → MinIO warehouse',
    schedule_interval='0 2 * * *',
    start_date=datetime(2025, 11, 29),
    catchup=False,
    tags=['football', 'etl', 'minio', 'duckdb'],
    default_args={
        'owner': 'airflow',
        'depends_on_past': False,
        'email_on_failure': False,
        'email_on_retry': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
)
def football_analytics_etl():
    """
    Football Analytics ETL DAG using TaskFlow API.
    
    Orchestrates the complete data pipeline:
    1. Extract from API → MinIO staging
    2. Transform & Load → MinIO warehouse
    """
    
    @task(task_id='extract_to_minio_staging')
    def extract_task():
        return extract_data()
    
    @task(task_id='transform_and_load')
    def transform_task():
        return transform_data(leagues=['premier-league', 'la-liga'])
    
    extract_task() >> transform_task()

football_analytics_etl()
