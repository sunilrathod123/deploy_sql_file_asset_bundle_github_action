CREATE TABLE IF NOT EXISTS dev.gold.dim_batch_new
AS
SELECT *
FROM dev.gold.dim_batch;



CREATE TABLE IF NOT EXISTS dev.gold.dim_batch_new_github_action
AS
SELECT *
FROM dev.gold.dim_batch;