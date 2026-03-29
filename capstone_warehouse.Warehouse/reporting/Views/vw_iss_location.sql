-- Auto Generated (Do not modify) FE25A6BA0CE81F67780410C79D9FA3F5DDF92BEE732B32A3E833C33A600988DA
CREATE VIEW reporting.vw_iss_location AS
SELECT
    epoch_ts,
    event_time,
    latitude,
    longitude,
    source_id,
    ingested_at,
    CASE
        WHEN latitude BETWEEN -23.5 AND 23.5 THEN 'Tropical'
        WHEN latitude BETWEEN 23.5 AND 66.5 THEN 'Northern Temperate'
        WHEN latitude BETWEEN -66.5 AND -23.5 THEN 'Southern Temperate'
        WHEN latitude > 66.5 THEN 'Arctic'
        ELSE 'Antarctic'
    END AS climate_zone,
    ROUND(CAST(latitude AS FLOAT), 2) AS lat_rounded,
    ROUND(CAST(longitude AS FLOAT), 2) AS lon_rounded
FROM capestone_lakehouse.dbo.silver_iss_location;