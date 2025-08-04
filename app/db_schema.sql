drop schema building_power cascade

create schema building_power

CREATE TABLE IF NOT EXISTS building_power.processed_files (
    filename TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    rows_processed INTEGER
);

CREATE TABLE IF NOT EXISTS building_power.building_power (
sample_time TIMESTAMPTZ NOT NULL,
electricity_ceiling_fan_energy_consumption float,
electricity_clothes_dryer_energy_consumption float,
electricity_clothes_washer_energy_consumption float,
electricity_cooling_energy_consumption float,
electricity_cooling_fans_pumps_energy_consumption float,
electricity_dishwasher_energy_consumption float,
electricity_freezer_energy_consumption float,
electricity_heating_energy_consumption float,
electricity_heating_fans_pumps_energy_consumption float,
electricity_heating_hp_bkup_energy_consumption float,
electricity_heating_hp_bkup_fa_energy_consumption float,
electricity_hot_water_energy_consumption float,
electricity_lighting_exterior_energy_consumption float,
electricity_lighting_garage_energy_consumption float,
electricity_lighting_interior_energy_consumption float,
electricity_mech_vent_energy_consumption float,
electricity_net_energy_consumption float,
electricity_permanent_spa_heat_energy_consumption float,
electricity_permanent_spa_pump_energy_consumption float,
electricity_plug_loads_energy_consumption float,
electricity_pool_heater_energy_consumption float,
electricity_pool_pump_energy_consumption float,
electricity_pv_energy_consumption float,
electricity_range_oven_energy_consumption float,
electricity_refrigerator_energy_consumption float,
electricity_total_energy_consumption float,
electricity_well_pump_energy_consumption float,
site_energy_net_energy_consumption float,
site_energy_total_energy_consumption float,
load_cooling_energy_delivered_kbtu float,
load_heating_energy_delivered_kbtu float,
load_hot_water_energy_delivered_kbtu float,
outdoor_air_dryblub_temp_c float,
zone_mean_air_temp_air_source_heat_pump_airloop_ret_air_zone_c float,
zone_mean_air_temp_attic_unvented_c float,
zone_mean_air_temp_attic_vented_c float,
zone_mean_air_temp_basement_unconditioned_c float,
zone_mean_air_temp_central_ac_airloop_ret_air_zone_c float,
zone_mean_air_temp_central_ac_and_furnace_airloop_ret_air_zone_c float,
zone_mean_air_temp_conditioned_space_c float,
zone_mean_air_temp_crawlspace_unvented_c float,
zone_mean_air_temp_crawlspace_vented_c float,
zone_mean_air_temp_furnace_airloop_ret_air_zone_c float,
zone_mean_air_temp_garage_c float,
zone_mean_air_temp_ground_source_heat_pump_airloop_ret_air_zone_c float,
bldg_id BIGINT,
source_file TEXT,
PRIMARY KEY (sample_time, bldg_id)
);

-- Convert to hypertable
SELECT create_hypertable(
    'building_power.building_power',
    'sample_time',
    chunk_time_interval => INTERVAL '1 week',
    if_not_exists => TRUE
);

CREATE MATERIALIZED VIEW IF NOT EXISTS building_power.daily_energy
WITH (timescaledb.continuous) AS
SELECT
    bldg_id,
    time_bucket('1 day', sample_time) AS day,
    -- Sum metrics for total daily consumption
    sum(electricity_net_energy_consumption) AS electricity_net_energy_consumption,
    sum(electricity_pv_energy_consumption) AS electricity_pv_energy_consumption,
    sum(electricity_total_energy_consumption) AS electricity_total_energy_consumption,
    sum(site_energy_net_energy_consumption) AS site_energy_net_energy_consumption,
    sum(site_energy_total_energy_consumption) AS site_energy_total_energy_consumption    
FROM building_power.building_power
GROUP BY bldg_id, day
WITH NO DATA;



CREATE INDEX IF NOT EXISTS idx_building_power_time ON building_power.building_power(sample_time);
CREATE INDEX IF NOT EXISTS idx_building_power_building_id ON building_power.building_power(bldg_id);

SELECT add_continuous_aggregate_policy('building_power.daily_energy',
  start_offset => INTERVAL '30 days',
  end_offset => INTERVAL '1 hour',
  schedule_interval => INTERVAL '1 day');
