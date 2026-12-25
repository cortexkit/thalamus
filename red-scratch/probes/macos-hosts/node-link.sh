#!/usr/bin/env bash
# Dependency links live in cached source trees, but their targets can be per-job.
stage_node_modules() {
  local source=$1 destination=$2
  if [ -L "$destination" ]; then
    if [ -e "$destination" ]; then
      return 0
    fi
    rm "$destination" || return
  elif [ -e "$destination" ]; then
    printf 'refusing non-symlink dependency path: %s\n' "$destination" >&2
    return 1
  fi
  ln -s "$source" "$destination"
}
