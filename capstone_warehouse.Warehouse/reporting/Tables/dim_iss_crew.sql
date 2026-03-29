CREATE TABLE [reporting].[dim_iss_crew] (

	[crew_key] bigint IDENTITY NOT NULL, 
	[astronaut_id] varchar(50) NOT NULL, 
	[astronaut_name] varchar(100) NOT NULL, 
	[role] varchar(50) NOT NULL, 
	[nationality] varchar(50) NOT NULL, 
	[valid_from] datetime2(6) NOT NULL, 
	[valid_to] datetime2(6) NULL, 
	[is_current] bit NOT NULL
);