import asyncio
import asyncpg
import pandas as pd
import os
import random
from pathlib import Path
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor
from tqdm.asyncio import tqdm_asyncio
import time
# Use pyarrow for more efficient streaming
import pyarrow.parquet as pq
from dotenv import load_dotenv
import io

load_dotenv()

# --- CONFIGURATION ---
DATA_DIR = Path(os.getenv('RAW_DATA_DIR', './data'))
PROCESSED_LOG_TABLE = "building_power.processed_files"
TABLE_NAME = "building_power.building_power"
#TABLE_NAME = "building_power"
MAX_WORKERS = 8
FILES_PER_BATCH = 10
BATCH_PROCESS_SLEEP = 1  # seconds between batches

# --- UTILITIES ---
async def create_db_pool():
    return await asyncpg.create_pool(
        min_size=1,
        max_size=32,
        command_timeout=5*60
    )

async def is_file_processed(pool, filename):
    async with pool.acquire() as conn:
        return await conn.fetchval(
            f"""SELECT EXISTS (
                SELECT 1 
                FROM building_power.building_power 
                WHERE source_file = $1
                LIMIT 1
                );""",
                filename
        )

async def mark_file_processed(pool, filename, row_count, conn):    
    await conn.execute(
        f"""INSERT INTO {PROCESSED_LOG_TABLE} 
            (filename, rows_processed) 
            VALUES ($1, $2) 
            ON CONFLICT DO NOTHING""",
        filename, row_count
    )

def parse_parquet(file_path):
    """Stream parquet file in chunks to avoid memory issues"""
    print(f"Reading {file_path.name}...")
    try:   
        table = pq.read_table(file_path)
        df = table.to_pandas()        
        df.reset_index(inplace=True)
        return df
    except Exception as e:
        print(f"Error reading {file_path.name}: {str(e)}")
        return pd.DataFrame()

def format_rows(df):
    print(f"Formatting {len(df)} rows...")
    """Generator to yield rows one by one"""
    for record in df.itertuples(index=False):
        yield tuple(x if pd.notna(x) else None for x in record)

# --- DATABASE TASK ---
async def process_file(file_path, pool, columns):
    print(f"Processing file: {file_path.name}")

    # Create a mapping dictionary from source columns to target columns
    column_mapping = {
        'timestamp': 'sample_time',
        'out.electricity.ceiling_fan.energy_consumption': 'electricity_ceiling_fan_energy_consumption',
        'out.electricity.clothes_dryer.energy_consumption': 'electricity_clothes_dryer_energy_consumption',
        'out.electricity.clothes_washer.energy_consumption': 'electricity_clothes_washer_energy_consumption',
        'out.electricity.cooling.energy_consumption': 'electricity_cooling_energy_consumption',
        'out.electricity.cooling_fans_pumps.energy_consumption': 'electricity_cooling_fans_pumps_energy_consumption',
        'out.electricity.dishwasher.energy_consumption': 'electricity_dishwasher_energy_consumption',
        'out.electricity.freezer.energy_consumption': 'electricity_freezer_energy_consumption',
        'out.electricity.heating.energy_consumption': 'electricity_heating_energy_consumption',
        'out.electricity.heating_fans_pumps.energy_consumption': 'electricity_heating_fans_pumps_energy_consumption',
        'out.electricity.heating_hp_bkup.energy_consumption': 'electricity_heating_hp_bkup_energy_consumption',
        'out.electricity.heating_hp_bkup_fa.energy_consumption': 'electricity_heating_hp_bkup_fa_energy_consumption',
        'out.electricity.hot_water.energy_consumption': 'electricity_hot_water_energy_consumption',
        'out.electricity.lighting_exterior.energy_consumption': 'electricity_lighting_exterior_energy_consumption',
        'out.electricity.lighting_garage.energy_consumption': 'electricity_lighting_garage_energy_consumption',
        'out.electricity.lighting_interior.energy_consumption': 'electricity_lighting_interior_energy_consumption',
        'out.electricity.mech_vent.energy_consumption': 'electricity_mech_vent_energy_consumption',
        'out.electricity.net.energy_consumption': 'electricity_net_energy_consumption',
        'out.electricity.permanent_spa_heat.energy_consumption': 'electricity_permanent_spa_heat_energy_consumption',
        'out.electricity.permanent_spa_pump.energy_consumption': 'electricity_permanent_spa_pump_energy_consumption',
        'out.electricity.plug_loads.energy_consumption': 'electricity_plug_loads_energy_consumption',
        'out.electricity.pool_heater.energy_consumption': 'electricity_pool_heater_energy_consumption',
        'out.electricity.pool_pump.energy_consumption': 'electricity_pool_pump_energy_consumption',
        'out.electricity.pv.energy_consumption': 'electricity_pv_energy_consumption',
        'out.electricity.range_oven.energy_consumption': 'electricity_range_oven_energy_consumption',
        'out.electricity.refrigerator.energy_consumption': 'electricity_refrigerator_energy_consumption',
        'out.electricity.total.energy_consumption': 'electricity_total_energy_consumption',
        'out.electricity.well_pump.energy_consumption': 'electricity_well_pump_energy_consumption',
        'out.site_energy.net.energy_consumption': 'site_energy_net_energy_consumption',
        'out.site_energy.total.energy_consumption': 'site_energy_total_energy_consumption',
        'out.load.cooling.energy_delivered.kbtu': 'load_cooling_energy_delivered_kbtu',
        'out.load.heating.energy_delivered.kbtu': 'load_heating_energy_delivered_kbtu',
        'out.load.hot_water.energy_delivered.kbtu': 'load_hot_water_energy_delivered_kbtu',
        'out.outdoor_air_dryblub_temp.c': 'outdoor_air_dryblub_temp_c',
        'out.zone_mean_air_temp.air_source_heat_pump_airloop_ret_air_zone.c': 'zone_mean_air_temp_air_source_heat_pump_airloop_ret_air_zone_c',
        'out.zone_mean_air_temp.attic_unvented.c': 'zone_mean_air_temp_attic_unvented_c',
        'out.zone_mean_air_temp.attic_vented.c': 'zone_mean_air_temp_attic_vented_c',
        'out.zone_mean_air_temp.basement_unconditioned.c': 'zone_mean_air_temp_basement_unconditioned_c',
        'out.zone_mean_air_temp.central_ac_airloop_ret_air_zone.c': 'zone_mean_air_temp_central_ac_airloop_ret_air_zone_c',
        'out.zone_mean_air_temp.central_ac_and_furnace_airloop_ret_air_zone.c': 'zone_mean_air_temp_central_ac_and_furnace_airloop_ret_air_zone_c',
        'out.zone_mean_air_temp.conditioned_space.c': 'zone_mean_air_temp_conditioned_space_c',
        'out.zone_mean_air_temp.crawlspace_unvented.c': 'zone_mean_air_temp_crawlspace_unvented_c',
        'out.zone_mean_air_temp.crawlspace_vented.c': 'zone_mean_air_temp_crawlspace_vented_c',
        'out.zone_mean_air_temp.furnace_airloop_ret_air_zone.c': 'zone_mean_air_temp_furnace_airloop_ret_air_zone_c',
        'out.zone_mean_air_temp.garage.c': 'zone_mean_air_temp_garage_c',
        'out.zone_mean_air_temp.ground_source_heat_pump_airloop_ret_air_zone.c': 'zone_mean_air_temp_ground_source_heat_pump_airloop_ret_air_zone_c',
        'bldg_id': 'bldg_id'
    }

    # Define the target columns in the exact order you want
    target_columns = [   
        'sample_time',     
        'electricity_ceiling_fan_energy_consumption',
        'electricity_clothes_dryer_energy_consumption',
        'electricity_clothes_washer_energy_consumption',
        'electricity_cooling_energy_consumption',
        'electricity_cooling_fans_pumps_energy_consumption',
        'electricity_dishwasher_energy_consumption',
        'electricity_freezer_energy_consumption',
        'electricity_heating_energy_consumption',
        'electricity_heating_fans_pumps_energy_consumption',
        'electricity_heating_hp_bkup_energy_consumption',
        'electricity_heating_hp_bkup_fa_energy_consumption',
        'electricity_hot_water_energy_consumption',
        'electricity_lighting_exterior_energy_consumption',
        'electricity_lighting_garage_energy_consumption',
        'electricity_lighting_interior_energy_consumption',
        'electricity_mech_vent_energy_consumption',
        'electricity_net_energy_consumption',
        'electricity_permanent_spa_heat_energy_consumption',
        'electricity_permanent_spa_pump_energy_consumption',
        'electricity_plug_loads_energy_consumption',
        'electricity_pool_heater_energy_consumption',
        'electricity_pool_pump_energy_consumption',
        'electricity_pv_energy_consumption',
        'electricity_range_oven_energy_consumption',
        'electricity_refrigerator_energy_consumption',
        'electricity_total_energy_consumption',
        'electricity_well_pump_energy_consumption',
        'site_energy_net_energy_consumption',
        'site_energy_total_energy_consumption',
        'load_cooling_energy_delivered_kbtu',
        'load_heating_energy_delivered_kbtu',
        'load_hot_water_energy_delivered_kbtu',
        'outdoor_air_dryblub_temp_c',
        'zone_mean_air_temp_air_source_heat_pump_airloop_ret_air_zone_c',
        'zone_mean_air_temp_attic_unvented_c',
        'zone_mean_air_temp_attic_vented_c',
        'zone_mean_air_temp_basement_unconditioned_c',
        'zone_mean_air_temp_central_ac_airloop_ret_air_zone_c',
        'zone_mean_air_temp_central_ac_and_furnace_airloop_ret_air_zone_c',
        'zone_mean_air_temp_conditioned_space_c',
        'zone_mean_air_temp_crawlspace_unvented_c',
        'zone_mean_air_temp_crawlspace_vented_c',
        'zone_mean_air_temp_furnace_airloop_ret_air_zone_c',
        'zone_mean_air_temp_garage_c',
        'zone_mean_air_temp_ground_source_heat_pump_airloop_ret_air_zone_c',
        'bldg_id',
        'source_file'
    ]

    try:
        # Check if file already processed
        if await is_file_processed(pool, file_path.name):
            print(f"Skipping already processed: {file_path.name}")
            return 0

        # Run the blocking pandas operation in a separate thread
        loop = asyncio.get_event_loop()
        df = await loop.run_in_executor(None, parse_parquet, file_path)
        
        if df.empty:
            return 0

        # Create the new DataFrame with mapped columns
        new_df = pd.DataFrame()

        # Map and rename columns
        for source_col, target_col in column_mapping.items():
            if source_col in df.columns:
                new_df[target_col] = df[source_col]

        # Add the additional columns (assuming bldg_id is calculated elsewhere
        # or can be added here)
        new_df['source_file'] = file_path.name
        
        new_df['sample_time'] = pd.to_datetime(df['timestamp'], unit='s')
        
        # Ensure all target columns exist (fill missing with NaN)
        for col in target_columns:
            if col not in new_df.columns:
                new_df[col] = pd.NA

        # Reorder columns to match target order
        new_df = new_df[target_columns]
        
        print(f"{file_path.name}: Acquiring pool connection for {file_path.name}...")
        async with pool.acquire() as conn:            
            # Prepare records as a list of tuples for efficient bulk insert
            # The 'records' will be a list of tuples, where each tuple is a row
            #new_df['sample_time'] = pd.to_datetime(new_df['sample_time']).dt.to_pydatetime()
            #records = new_df.to_records(index=False).tolist()
            new_df['sample_time'] = pd.to_datetime(new_df['sample_time']).dt.tz_localize('UTC')
            records = list(new_df.itertuples(index=False, name=None))

            # Split the TABLE_NAME into schema and relation for robust handling
            schema_name, relation_name = TABLE_NAME.split('.')

            # Use copy_records_to_table with separate schema and table names
            # This is the most reliable way to handle case-sensitivity and quoting.
            print(f"{file_path.name}: Copying records to {schema_name}.{relation_name}...")
            start_time = time.time()
            await conn.copy_records_to_table(
                table_name=relation_name,
                schema_name=schema_name,
                records=records,
                columns=target_columns
            )
            elapsed_ms = (time.time() - start_time) * 1000
            row_count = len(new_df)
            print(f"{file_path.name}: Ok ({elapsed_ms:.2f} ms)")
            await mark_file_processed(pool, file_path.name, row_count, conn)
            print(f"Processed {file_path.
                               name} ({row_count} rows)")
            return row_count
    except Exception as e:
        print(f"{file_path.name}: Error processing {file_path.name}: {str(e)}")
        return 0


async def check_relation_exists(pool, schema_name, relation_name):
    """
    Performs a case-sensitive check to see if a table exists.
    """
    query = """
        SELECT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
        )
    """
    result = await pool.fetchval(query, schema_name, relation_name)
    
    if result:
        print(f"✓ Found relation: {schema_name}.{relation_name}")
        return True
    else:
        print("✗ Relation not found. Please check the following:")
        print(f"  - The schema '{schema_name}' exists and is spelled correctly (case-sensitive).")
        print(f"  - The table '{relation_name}' exists within that schema and is spelled correctly (case-sensitive).")
        return False



# --- MAIN LOOP ---
async def main():
    if not DATA_DIR.exists():
        raise ValueError(f"Invalid DATA_DIR: {DATA_DIR}")

    # Create database connection pool
    db_pool = await create_db_pool()

    # Run the relation check before proceeding
    # if not await check_relation_exists(db_pool, TABLE_NAME):
    #     await db_pool.close()
    #     return
    
    # Get column list from database
    async with db_pool.acquire() as conn:
        columns = await conn.fetch(
            f"""SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = $1 AND table_name = $2
                ORDER BY ordinal_position""",
            *TABLE_NAME.split('.')
        )
        columns = [r['column_name'] for r in columns]

    # Process files in directory without loading all at once
    processed_count = 0
    start_time = time.time()
    
    # Use a generator to find files
    def file_generator():
        for f in DATA_DIR.glob("*.parquet"):
            yield f

    # Process files in batches with progress
    
    batch = []
    for file_path in file_generator():
        batch.append(file_path)
        
        if len(batch) >= FILES_PER_BATCH:
            tasks = [
                process_file(file_path, db_pool, columns)
                for file_path in batch
            ]
            print(f"\nProcessing batch of {len(batch)} files...")
            results = await asyncio.gather(*tasks)
            print(f"Batch completed. Processed {sum(results)} rows.")
            processed_count += sum(results)
            batch = []            
            
            # Small sleep between batches to avoid overwhelming system
            #await asyncio.sleep(BATCH_PROCESS_SLEEP)
            # Print summary
            duration = time.time() - start_time
            print(f"\nProcessed {processed_count} rows in {duration:.2f} seconds")
    
    # Process remaining files in last batch
    if batch:
        tasks = [
            process_file(file_path, db_pool, columns)
            for file_path in batch
        ]
        results = await tqdm_asyncio.gather(*tasks)
        processed_count += sum(results)
       

    await db_pool.close()

if __name__ == "__main__":
    asyncio.run(main())