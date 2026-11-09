# The MySQL image sources this file once when it creates the demo database.
(
    set -e
    umask 077
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' EXIT
    relaykeys -services caller,square,sum -out "$dir"

    for service in caller square sum; do
        password=$(openssl rand -hex 24)
        docker_process_sql <<SQL
CREATE DATABASE \`$service\`;
CREATE USER '$service'@'%' IDENTIFIED BY '$password';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$service\`.* TO '$service'@'%';
SQL
        docker_process_sql --database="$service" < /demo/schema.sql

        # Each program mounts only its own directory, read-only.
        printf '%s:%s@tcp(mysql:3306)/%s' "$service" "$password" "$service" > "/demo/$service/mysql.dsn"
        cp "$dir/$service.key" "/demo/$service/private.key"
        cp "$dir/trusted.json" "/demo/$service/trusted.json"
    done
)
