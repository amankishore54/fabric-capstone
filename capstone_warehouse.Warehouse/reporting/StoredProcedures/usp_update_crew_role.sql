CREATE PROCEDURE reporting.usp_update_crew_role
    @astronaut_id   VARCHAR(50),
    @new_role       VARCHAR(50),
    @effective_date DATETIME2(6)
AS
BEGIN
    -- Step 1: Close current record
    UPDATE reporting.dim_iss_crew
    SET
        valid_to   = @effective_date,
        is_current = 0
    WHERE astronaut_id = @astronaut_id
    AND   is_current   = 1;

    -- Step 2: Insert new current record
    INSERT INTO reporting.dim_iss_crew
        (astronaut_id, astronaut_name, role, nationality, valid_from, valid_to, is_current)
    SELECT
        astronaut_id,
        astronaut_name,
        @new_role,
        nationality,
        @effective_date,
        NULL,
        1
    FROM reporting.dim_iss_crew
    WHERE astronaut_id = @astronaut_id
    AND   is_current   = 0
    AND   valid_to     = @effective_date;
END;