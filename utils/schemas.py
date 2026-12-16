TRIP_UPDATES_SCHEMA = (
    "gtfs_mode STRING, entity_id STRING, trip_id STRING, route_id STRING, "
    "start_date STRING, vehicle_id STRING, "
    "stop_time_updates ARRAY<STRUCT<stop_sequence: INT, stop_id: STRING, "
    "arrival_delay: INT, departure_delay: INT, arrival_time: BIGINT, departure_time: BIGINT, "
    "schedule_relationship: STRING>>, trip_schedule_relationship STRING, poll_timestamp TIMESTAMP"
)
VEHICLE_POSITIONS_SCHEMA = "gtfs_mode STRING, entity_id STRING, poll_timestamp TIMESTAMP, raw_json STRING"
SCHEMAS = {"trip_updates": TRIP_UPDATES_SCHEMA, "vehicle_positions": VEHICLE_POSITIONS_SCHEMA}