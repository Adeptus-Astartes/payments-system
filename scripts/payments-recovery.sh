#!/bin/sh
# Local PostgreSQL 17 sandbox. Restore only into an isolated disposable instance.
set -eu
umask 077
source_container=${PAYMENTS_POSTGRES_CONTAINER:-payments-postgres}
script_dir=$(CDPATH='' cd "$(dirname "$0")" && pwd)
scratch=
temp_file=
cleanup() {
  if [ -n "$scratch" ]; then docker stop "$scratch" >/dev/null; fi
  if [ -n "$temp_file" ]; then rm -f "$temp_file"; fi
}
trap cleanup EXIT
trap 'exit 1' INT TERM

case "${1:-}" in
  backup)
    [ "$#" = 2 ] || { echo "Usage: $0 backup /private/path/payments.dump" >&2; exit 2; }
    temp_file=$(mktemp "$2.XXXXXX")
    docker exec "$source_container" sh -ec '
      exec pg_dump --format=custom --no-owner --no-acl -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-${POSTGRES_USER:-postgres}}"
    ' > "$temp_file"
    # Hard-link only after a complete dump. Existing archives must never be replaced.
    [ ! -d "$2" ] && ln "$temp_file" "$2" || { echo "Choose a new archive path" >&2; exit 1; }
    echo "Saved $2"
    ;;
  drill)
    [ "$#" = 2 ] && [ -s "$2" ] || { echo "Usage: $0 drill /private/path/payments.dump" >&2; exit 2; }
    scratch=$(docker run --rm -d --network none -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17-alpine)
    tries=0
    until docker exec "$scratch" pg_isready -h 127.0.0.1 -U postgres >/dev/null; do
      tries=$((tries+1))
      [ "$tries" -lt 30 ] || { echo "Restore database unavailable" >&2; exit 1; }
      sleep 1
    done
    docker exec -i "$scratch" pg_restore -U postgres -d postgres --single-transaction --exit-on-error \
      --no-owner --no-acl < "$2"
    docker exec -i "$scratch" psql -X -U postgres -v ON_ERROR_STOP=1 < "$script_dir/verify-restore.sql"
    echo "Restore drill passed"
    ;;
  inspect)
    [ "$#" = 1 ] || exit 2
    docker exec -i "$source_container" sh -ec '
      exec psql -X -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-${POSTGRES_USER:-postgres}}"
    ' < "$script_dir/review.sql"
    ;;
  *)
    echo "Usage: $0 {backup FILE | drill FILE | inspect}" >&2
    exit 2
    ;;
esac
