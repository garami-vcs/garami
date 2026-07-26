#!/usr/bin/env bash

set -euo pipefail

JJ_BIN="${JJ_BIN:-jj}"
ORACLE_TMP="$(mktemp -d "${TMPDIR:-/tmp}/garami-oracle.XXXXXXXX")"
GIT_REPO="$ORACLE_TMP/git"
UKE_REPO="$ORACLE_TMP/uke"
SHIM_DIR="$ORACLE_TMP/no-git"

cleanup() {
    if [[ -n "${ORACLE_TMP:-}" && "$ORACLE_TMP" == *"/garami-oracle."* ]]; then
        rm -rf -- "$ORACLE_TMP"
    fi
}
trap cleanup EXIT

mkdir -p "$SHIM_DIR"
printf '#!/usr/bin/env sh\nexit 97\n' >"$SHIM_DIR/git"
chmod +x "$SHIM_DIR/git"

JJ_CONFIG=(
    --config 'user.name="Garami Oracle"'
    --config 'user.email="oracle@example.invalid"'
    --config 'ui.color="never"'
    --config 'ui.paginate="never"'
)

run_jj() {
    "$JJ_BIN" "${JJ_CONFIG[@]}" "$@"
}

run_uke_offline() {
    if [[ "${GARAMI_ORACLE_DISABLE_NETWORK_SANDBOX:-0}" == 1 ]]; then
        PATH="$SHIM_DIR:$PATH" "$JJ_BIN" "${JJ_CONFIG[@]}" "$@"
    elif [[ "$(uname -s)" == "Darwin" && -x /usr/bin/sandbox-exec ]]; then
        PATH="$SHIM_DIR:$PATH" /usr/bin/sandbox-exec \
            -p '(version 1) (allow default) (deny network*)' \
            "$JJ_BIN" "${JJ_CONFIG[@]}" "$@"
    else
        PATH="$SHIM_DIR:$PATH" "$JJ_BIN" "${JJ_CONFIG[@]}" "$@"
    fi
}

create_history() {
    local runner="$1"
    local repository="$2"

    printf 'one\n' >"$repository/alpha.txt"
    "$runner" -R "$repository" describe -m alpha

    "$runner" -R "$repository" new -m beta
    printf 'two\n' >"$repository/beta.txt"
    ln -s alpha.txt "$repository/link.txt"
    chmod +x "$repository/alpha.txt"
    "$runner" -R "$repository" status >/dev/null

    "$runner" -R "$repository" new -m gamma
    printf 'one changed\n' >"$repository/alpha.txt"
    rm "$repository/beta.txt"
    "$runner" -R "$repository" bookmark set main -r @
    "$runner" -R "$repository" tag set v1 -r @-

    "$runner" -R "$repository" undo
    "$runner" -R "$repository" redo
}

snapshot() {
    local runner="$1"
    local repository="$2"
    local destination="$3"

    (
        cd "$repository"
        repository=.

        {
        printf '%s\n' '[graph]'
        "$runner" -R "$repository" log -r 'all()' --reversed --no-graph \
            -T 'if(root, "ROOT\n", description.first_line() ++ "|" ++
                parents.map(|p| p.description().first_line()).join(",") ++ "\n")'
        printf '%s\n' '[bookmarks]'
        "$runner" -R "$repository" bookmark list \
            -T 'name ++ "|" ++ normal_target.description().first_line() ++ "\n"'
        printf '%s\n' '[tags]'
        "$runner" -R "$repository" tag list \
            -T 'name ++ "|" ++ normal_target.description().first_line() ++ "\n"'
        printf '%s\n' '[beta-files]'
        "$runner" -R "$repository" file list -r 'description(exact:"beta\n")'
        printf '%s\n' '[beta-alpha]'
        "$runner" -R "$repository" file show -r 'description(exact:"beta\n")' root:alpha.txt
        printf '%s\n' '[beta-link]'
        "$runner" -R "$repository" file show -r 'description(exact:"beta\n")' root:link.txt
        printf '%s\n' '[gamma-files]'
        "$runner" -R "$repository" file list -r 'description(exact:"gamma\n")'
        printf '%s\n' '[gamma-alpha]'
        "$runner" -R "$repository" file show -r 'description(exact:"gamma\n")' root:alpha.txt
        } >"$destination"
    )
}

run_jj git init --no-colocate "$GIT_REPO"
run_jj uke init "$UKE_REPO"

create_history run_jj "$GIT_REPO"
create_history run_uke_offline "$UKE_REPO"

if find "$UKE_REPO" -type d -name .git -print -quit | grep -q .; then
    printf '%s\n' 'Ukemi repository contains a forbidden .git directory' >&2
    exit 1
fi

snapshot run_jj "$GIT_REPO" "$ORACLE_TMP/git.snapshot"
snapshot run_uke_offline "$UKE_REPO" "$ORACLE_TMP/uke.snapshot"

if ! diff -u "$ORACLE_TMP/git.snapshot" "$ORACLE_TMP/uke.snapshot"; then
    printf '%s\n' 'Normalized Git and Ukemi behavior differs' >&2
    exit 1
fi

printf '%s\n' 'Git and Ukemi local behavior matches; Ukemi ordinary commands ran offline.'
