-- Auto Generated (Do not modify) E449DA73E86995B045A27ECD77D1606622F6FB97742806B0B78BD7DE3C24A6BD
CREATE VIEW reporting.vw_crew_american AS
SELECT
    crew_key,
    astronaut_name,
    role,
    nationality,
    valid_from,
    valid_to,
    is_current
FROM reporting.dim_iss_crew
WHERE nationality = 'American'
AND   is_current  = 1;