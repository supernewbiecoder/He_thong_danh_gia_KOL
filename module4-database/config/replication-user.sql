-- Create a dedicated PostgreSQL replication account.
CREATE ROLE kol_replicator
    WITH REPLICATION
    LOGIN
    PASSWORD :'replication_password';
