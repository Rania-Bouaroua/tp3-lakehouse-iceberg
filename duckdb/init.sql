-- Lu par DuckDB à chaque lancement (option -init) : l'accès à MinIO
-- (sur ce poste, l'API S3 de MinIO est publiée sur le port 9010)
CREATE OR REPLACE SECRET minio (
    TYPE s3, KEY_ID 'minioadmin', SECRET 'minioadmin',
    ENDPOINT 'localhost:9010', URL_STYLE 'path', USE_SSL false);
ATTACH 'lake' AS lake (TYPE iceberg, ENDPOINT 'http://localhost:9181/iceberg', AUTHORIZATION_TYPE 'none');
