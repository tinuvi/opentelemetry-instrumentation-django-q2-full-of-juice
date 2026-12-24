#!/usr/bin/env bash

# Mutation tests of files of the library. Shows each mutant that no test noticed:
#
#   scripts/mutate.sh opentelemetry_instrumentation_django_q2/utils.py [another file]... [-- pattern of mutants]...
#   scripts/mutate.sh opentelemetry_instrumentation_django_q2/instrumentor.py -- '*_on_pre_execute*'
#   TESTS="tests/test_routine.py" scripts/mutate.sh opentelemetry_instrumentation_django_q2/routine.py
#
# It works on a copy: what mutmut keeps from one run gives wrong results in the next one
# when the code has changed.
set -euo pipefail

library=opentelemetry_instrumentation_django_q2
files=()
patterns=()
while [ $# -gt 0 ]; do
    if [ "$1" = "--" ]; then
        shift
        patterns=("$@")
        break
    fi
    if [[ "$1" != "$library"/*.py || ! -f "$1" ]]; then
        echo "$1 is not a file of $library/" >&2
        exit 2
    fi
    files+=("$1")
    shift
done
if [ ${#files[@]} -eq 0 ]; then
    echo "usage: scripts/mutate.sh $library/file.py... [-- pattern...]" >&2
    exit 2
fi
if [ ${#patterns[@]} -eq 0 ]; then
    for file in "${files[@]}"; do
        module=${file%.py}
        patterns+=("${module//\//.}.*")
    done
fi

copy=$(mktemp -d)
cp -R "$library" tests conftest.py manage.py pyproject.toml "$copy"
cd "$copy"
read -ra tests <<< "${TESTS:-tests/}"
quoted() { printf '"%s", ' "$@"; }
sed -i \
    -e "s|^\[tool\.mutmut\]$|&\nonly_mutate = [$(quoted "${files[@]}")]|" \
    -e "s|^\(pytest_add_cli_args_test_selection\) = .*|\1 = [$(quoted "${tests[@]}")]|" \
    pyproject.toml

mutmut run --max-children "${MAX_CHILDREN:-$(nproc)}" "${patterns[@]}"

echo
mutmut results | sed -n "/: \(not checked\|caught by type check\)$/!s/^ *//p" | tee left.txt
sed -n "s/: survived$//p" left.txt | xargs -r -P "$(nproc)" -I{} sh -c 'diff=$(mutmut show "{}"); printf "\n%s\n" "$diff"'
