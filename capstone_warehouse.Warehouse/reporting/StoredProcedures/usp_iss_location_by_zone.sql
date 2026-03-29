CREATE PROCEDURE reporting.usp_iss_location_by_zone
    @climate_zone VARCHAR(50)
AS
BEGIN
    SELECT
        epoch_ts,
        event_time,
        lat_rounded,
        lon_rounded,
        climate_zone,
        ingested_at
    FROM reporting.vw_iss_location
    WHERE climate_zone = @climate_zone
    ORDER BY event_time DESC;
END;