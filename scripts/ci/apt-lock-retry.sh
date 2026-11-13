#!/usr/bin/env bash
# Fresh cloud images can still be running their boot-time package update.
# Wait only for lock contention; ordinary package/network errors remain failures.
apt_with_lock_retry() {
  local deadline=$((SECONDS + 300)) output status
  while true; do
    if output=$(LC_ALL=C apt-get -o DPkg::Lock::Timeout=30 "$@" 2>&1); then
      printf '%s\n' "$output"
      return 0
    else
      status=$?
    fi
    printf '%s\n' "$output"
    if (( SECONDS >= deadline )) || ! grep -Eq 'Could not get lock|Unable to lock directory|Unable to acquire the dpkg frontend lock' <<<"$output"; then
      return "$status"
    fi
    sleep 5
  done
}
