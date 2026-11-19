# The MySQL image sources this file once when it creates the demo database.
(
    set -e
    umask 077
    for directory in /demo/*/; do
        service=$(basename "$directory")
        password=$(openssl rand -hex 24)
        docker_process_sql <<SQL
CREATE DATABASE \`$service\`;
CREATE USER '$service'@'%' IDENTIFIED BY '$password';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$service\`.* TO '$service'@'%';
SQL
        docker_process_sql --database="$service" < /demo/schema.sql

        # Each program mounts only its own directory, read-only.
        printf '%s:%s@tcp(mysql:3306)/%s' "$service" "$password" "$service" > "/demo/$service/mysql.dsn"
    done
)
