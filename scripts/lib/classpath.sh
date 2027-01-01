# Sourced by scripts that run a JVM for a while.

# Prints classpath $1 with its changeable entries replaced by copies in the new directory $2: directories of compiled
# classes, and the jars in the local ivy repository, which "sbt publishLocal" overwrites in place. A JVM that runs from
# such a jar fails to load any class it has not loaded yet, and may then hang without a word. The order is kept.
# What lies in coursier's cache never changes, and is not copied
private_classpath() {
  local entry copy n=0
  local result=()
  mkdir -p "$2" || return 1
  while IFS= read -r entry; do
    if [[ -d $entry || $entry == "$HOME/.ivy2/local/"* ]]; then
      copy="$2/$(( n += 1 ))-$(basename "$entry")"
      cp -r "$entry" "$copy" || return 1
      entry=$copy
    fi
    result+=("$entry")
  done < <(tr ':' '\n' <<< "$1")
  local IFS=:
  printf '%s\n' "${result[*]}"
}
