-- Roles for the Module 3 end-to-end test, same as config/postgres/init/01-roles.sh with fixed
-- test passwords. A .sql file is read by psql, so it works on bind mounts that cannot be executed
-- (Docker Desktop on macOS).
CREATE ROLE kol_app LOGIN PASSWORD 'e2e-app';
CREATE ROLE kol_readonly LOGIN PASSWORD 'e2e-readonly';

REVOKE ALL ON DATABASE kol FROM PUBLIC;
GRANT CONNECT, TEMPORARY ON DATABASE kol TO kol_app;
GRANT CONNECT ON DATABASE kol TO kol_readonly;

CREATE SCHEMA kol AUTHORIZATION kol_app;
GRANT USAGE ON SCHEMA kol TO kol_readonly;

ALTER DEFAULT PRIVILEGES FOR ROLE kol_app IN SCHEMA kol GRANT SELECT ON TABLES TO kol_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE kol_app IN SCHEMA kol GRANT SELECT ON SEQUENCES TO kol_readonly;

ALTER ROLE kol_app SET search_path = kol;
ALTER ROLE kol_readonly SET search_path = kol;
