#!/bin/sh
set -eu
mc alias set wao http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing wao/wao
case "${1:-}" in
  bucket) ;;
  grant)
    # Only generated per-run policies and a new account from the local session.
    test "$#" -eq 3
    . "/platform-lab/$2/minio-users.env"
    case "$3" in
      raw-publisher) user="$PUBLISHER_USER"; secret="$PUBLISHER_SECRET";;
      history-processor) user="$PROCESSOR_USER"; secret="$PROCESSOR_SECRET";;
      replay-producer) user="$REPLAY_USER"; secret="$REPLAY_SECRET";;
      replay-processor) user="$REPLAY_PROCESSOR_USER"; secret="$REPLAY_PROCESSOR_SECRET";;
      history-loader) user="$LOADER_USER"; secret="$LOADER_SECRET";;
      replay-loader) user="$REPLAY_LOADER_USER"; secret="$REPLAY_LOADER_SECRET";;
      benchmark-recorder) user="$RECORDER_USER"; secret="$RECORDER_SECRET";;
      *) exit 2;;
    esac
    policy="wao-$3-${user##*-}"
    mc admin policy create wao "$policy" "/platform-lab/$2/policies/$3.json"
    mc admin user add wao "$user" "$secret" >/dev/null
    mc admin policy attach wao "$policy" --user "$user"
    ;;
  revoke-publisher)
    test "$#" -eq 2
    . "/platform-lab/$2/minio-users.env"
    mc admin user disable wao "$PUBLISHER_USER"
    ;;
  *) exit 2;;
esac
