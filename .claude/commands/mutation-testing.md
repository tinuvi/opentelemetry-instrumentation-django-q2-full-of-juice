---
description: Find what the tests of the library do not notice, with mutmut and pyrefly, and close those gaps
argument-hint: "[opentelemetry_instrumentation_django_q2/file.py]..."
---

# Mutation testing

Mutate $ARGUMENTS, or the functions of `opentelemetry_instrumentation_django_q2/` that the current branch changes when nothing is given, and write the tests that notice the mutants left alive.

## Run

In the background:

```bash
docker compose run --remove-orphans --rm integration-tests \
  scripts/mutate.sh opentelemetry_instrumentation_django_q2/instrumentor.py -- '*_on_pre_execute*' '*_record_failure*'
```

- Without `--` and its patterns, it mutates the whole file. The whole library takes about 3 minutes.
- `-e MAX_CHILDREN=4` limits how many mutants run at the same time, for a busy machine.
- It ends with exit code 0 even when mutants survive. The output ends with the diff of each one.
- `Could not find mutant for type error`: a mutant changed the type that pyrefly infers for an attribute. Annotate the attribute where it is assigned.

## Read each mutant left

- `no tests`: nothing covers it.
- `timeout`: caught, unless the machine was overloaded.
- `survived`:
  - It changes what a user of the library gets, such as a span, an attribute or a metric: write the test.
  - It changes nothing, or only the text of a message: accept it.
  - It shows that the code is wrong: report the defect. Never change the library just to kill a mutant.

Break by hand what mutmut can not judge:

- Code outside functions, properties and log lines are not mutated.
- `InterruptedAtAnyLineTests` is left out, see `pytest_add_cli_args` in `pyproject.toml`. Run it with `python manage.py test` against a mutant of the code that opens and closes a publish.

## Close

Run the new tests with `python manage.py test`, and then the same mutants again. Report the counts before and after, the survivors you accepted and why, and the defects.
