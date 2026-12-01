# How our testing works

We use the test tooling of postgres to run our tests. This tooling is very
simple but effective. The basics it runs a series of `.sql` scripts, gets
their output and stores that in `results/$sqlfilename.out`. It then compares the
actual output to the expected output with a simple `diff` command:

```bash
diff results/$sqlfilename.out expected/$sqlfilename.out
```

## Schedules

Which sql scripts to run is defined in a schedule file, e.g. `multi_schedule`,
`multi_mx_schedule`.

## Makefile

In our `Makefile` we have rules to run the different types of test schedules.
You can run them from the root of the repository like so:

```bash
# e.g. the multi_schedule
make install -j9 && make -C src/test/regress/ check-multi
```

Take a look at the makefile for a list of all the testing targets.

### Running a specific test

Often you want to run a specific test and don't want to run everything. You can
simply use `run_test.py [test_name]` script like below in that case. It detects the test schedule
and make target to run the given test.

```bash
src/test/regress/citus_tests/run_test.py multi_utility_warnings
```
You can pass `--repeat` or `r` parameter to run the given test for multiple times.

```bash
src/test/regress/citus_tests/run_test.py multi_utility_warnings -r 1000
```

Follower-schedule tests include their preceding setup tests and create a fresh
primary/follower cluster for each repetition, since they change replication topology.

Output-plugin-denial tests also include their preceding setup and use a cluster
with the Citus logical decoding plugin excluded from the allowlist.
Both routes support `--valgrind` while preserving these cluster settings.

To force the script to use base schedules rather than minimal ones, you can
pass `-b` or `--use-base-schedule`.

```bash
src/test/regress/citus_tests/run_test.py coordinator_shouldhaveshards -r 1000 --use-base-schedule
```

If you would like to run a specific test on a certain target you can use one
of the following commands to do so:

```bash
# If your tests needs almost no setup you can use check-minimal
make install -j9 && make -C src/test/regress/ check-minimal EXTRA_TESTS='multi_utility_warnings'
# For columnar specific tests, use check-columnar-minimal instead of check-minimal
make install -j9 && make -C src/test/regress/ check-columnar-minimal
# Often tests need some testing data, if you get missing table errors using
# check-minimal you should try check-base
make install -j9 && make -C src/test/regress/ check-base EXTRA_TESTS='with_prepare'
# Sometimes this is still not enough and some other test needs to be run before
# the test you want to run. You can do so by adding it to EXTRA_TESTS too.
make install -j9 && make -C src/test/regress/ check-base EXTRA_TESTS='add_coordinator coordinator_shouldhaveshards'
```


## Normalization

The output of tests is sadly not completely predictable. Still we want to
compare the output of different runs and error when the important things are
different. We do this by not using the regular system `diff` to compare files.
Instead we use `src/test/regress/bin/diff` which does the following things:

1. Change the `$sqlfilename.out` file by running it through `sed` using the
   `src/test/regress/bin/normalize.sed` file. This does stuff like replacing
   numbers that keep changing across runs with an `XXX` string, e.g. portnumbers
   or transaction numbers.
2. Backup the original output to `$sqlfilename.out.unmodified` in case it's
   needed for debugging
3. Compare the changed `results` and `expected` files with the system `diff`
   command.

## Updating the expected test output

Sometimes you add a test to an existing file, or test output changes in a way
that's not bad (possibly even good if support for queries is added). In those
cases you want to update the expected test output.
The way to do this is very simple, you run the test and copy the new .out file
in the `results` directory to the `expected` directory, e.g.:

```bash
make install -j9 && make -C src/test/regress/ check-minimal EXTRA_TESTS='multi_utility_warnings'
cp src/test/regress/{results,expected}/multi_utility_warnings.out
```

Or if it's a columnar test, you can use:

```bash
make install -j9 && make -C src/test/regress/ check-columnar-minimal EXTRA_TESTS='multi_utility_warnings'
cp src/test/regress/{results,expected}/multi_utility_warnings.out
```

## Adding a new test file

Adding a new test file is quite simple:

1. Write the SQL file in the `sql` directory
2. Add it to a schedule file, to make sure it's run in CI
3. Run the test
4. Check that the output is as expected
5. Copy the `.out` file from `results` to `expected`

## Isolation testing

See [`src/test/regress/spec/README.md`](https://github.com/citusdata/citus/blob/master/src/test/regress/spec/README.md)

## Pytest testing

See [`src/test/regress/citus_tests/test/README.md`](https://github.com/citusdata/citus/blob/master/src/test/regress/citus_tests/test/README.md)

## Upgrade testing

See [`src/test/regress/citus_tests/upgrade/README.md`](https://github.com/citusdata/citus/blob/master/src/test/regress/citus_tests/upgrade/README.md)

## Arbitrary configs testing

See [`src/test/regress/citus_tests/arbitrary_configs/README.md`](https://github.com/citusdata/citus/blob/master/src/test/regress/citus_tests/arbitrary_configsupgrade/README.md)

## Failure testing

See [`src/test/regress/mitmscripts/README.md`](https://github.com/citusdata/citus/blob/master/src/test/regress/mitmscripts/README.md)

## Perl test setup script

To automatically setup a citus cluster in tests we use our
`src/test/regress/pg_regress_multi.pl` script. This sets up a citus cluster and
then starts the standard postgres test tooling. You almost never have to change
this file.

## Handling different test outputs

Sometimes the test output changes because we run tests in different configurations.
The most common example is an output that changes in different Postgres versions.
We highly encourage to find a way to avoid these test outputs.
You can try the following, if applicable to the changing output:
- Change the test such that you still test what you want, but you avoid the different test outputs.
- Reduce the test verbosity via: `\set VERBOSITY terse`, `SET client_min_messages TO error`, etc
- Drop the specific test lines altogether, if the test is not critical.
- Use utility functions that modify the output to your preference,
like [coordinator_plan](https://github.com/citusdata/citus/blob/main/src/test/regress/sql/multi_test_helpers.sql#L23),
which modifies EXPLAIN output
- Add [a normalization rule](https://github.com/citusdata/citus/blob/main/ci/README.md#normalize_expectedsh)

Alternative test output files are highly discouraged, so only add one when strictly necessary.
In order to maintain a clean test suite, make sure to explain why it has an alternative
output in the test header, and when we can drop the alternative output file in the future.

For example:

```sql
--
-- MULTI_INSERT_SELECT
--
-- This test file has an alternative output because of the change in the
-- display of SQL-standard function's arguments in INSERT/SELECT in PG15.
-- The alternative output can be deleted when we drop support for PG14
--
```
Including important keywords, like "PG14", "PG15", "alternative output" will
help cleaning up in the future.

## Randomly failing tests

In CI sometimes a test fails randomly, we call these tests "flaky". To fix these
flaky tests see [`src/test/regress/flaky_tests.md`](https://github.com/citusdata/citus/blob/main/src/test/regress/flaky_tests.md)

## Running regression tests in mixed-version scenarios

The test runner supports running regression tests in mixed-version (N/N-1) scenarios,
where some or all nodes use an older Citus version. This is useful for verifying
backward compatibility.

### Environment variables

Three environment variables control mixed-version behavior:

| Variable | Description |
|---|---|
| `CITUSVERSION` | The Citus extension version to create (e.g. `13.2-1`). When set, `CREATE EXTENSION citus VERSION '<version>'` is used instead of the default. |
| `CITUSLIBDIR` | Path to a directory containing the older `citus.so` library (e.g. `~/citus-libs/17/v13.2.0`). When set, the specified library is loaded instead of the currently installed one. |
| `N1MODE` | Controls which nodes use the older version. Valid values: `all` (all nodes), `workeronly` (only worker 1), `coordinatoronly` (only the coordinator). |

When `CITUSVERSION` or `CITUSLIBDIR` is set, the test runner automatically disables
version checks (`citus.enable_version_checks=off`, `columnar.enable_version_checks=off`).

### Supported scenarios

| Scenario | Description | Variables |
|---|---|---|
| SQL version N-1 | All nodes create the Citus extension at an older version | `CITUSVERSION=13.2-1 N1MODE=all` |
| Library version N-1 | All nodes load `citus.so` from an older release | `CITUSLIBDIR=~/citus-libs/17/v13.2.0 N1MODE=all` |
| Worker N-1 | Only worker 1 uses the older library and extension version | `CITUSLIBDIR=~/citus-libs/18/v14.0 CITUSVERSION=14.0-1` |
| Coordinator N-1 | Only the coordinator uses the older library and extension version | `CITUSLIBDIR=~/citus-libs/17/v13.2.0 CITUSVERSION=13.2-1 N1MODE=coordinatoronly` |

### Schedule considerations

Not all schedules are compatible with N-1 testing:

- **`isolation_current_schedule`**: `check-isolation` appends these tests
   unless `CITUSLIBDIR` and `N1MODE=all` or `N1MODE=coordinatoronly` select an older
   coordinator library. SQL-N-1 and worker-N-1 still run them.
- **`check-multi-1-create-citus`** and **`check-multi-mx`**: These schedules drop and recreate the
   Citus extension using the default version, which is incompatible with N-1 setups.
- **`check-vanilla`**: The test preparation steps have not yet been adapted for N-1 workflows.
- **`check-operations-1-create-citus`**: Six-worker operations tests requiring fixes
  absent from the N-1 coordinator library run only in the normal test matrix.
- **`check-add-backup-node`**: When `CITUSLIBDIR` is set and `N1MODE` is `all` or
  `coordinatoronly`, a generated schedule omits the clone promotion tests that require the
  coordinator library of this release: `multi_add_node_from_backup_negative`,
  `multi_add_node_from_backup_coordinator`, `multi_add_node_from_backup_concurrent`,
  `multi_add_node_from_backup_fence`, `multi_add_node_from_backup_identity_failure` and
  `multi_add_node_from_backup_reference_tables`. SQL-only and worker-only N-1 runs still
  include them.

The `multi_1_create_citus_schedule` was split out from `multi_1_schedule` to isolate tests that
drop/create the Citus extension, so the remaining `multi_1_schedule` tests can be reused safely
in N-1 scenarios.

### Local testing

#### Prerequisites

1. Install the older Citus version you want to test against (e.g. 13.2).
2. Copy the `citus.so` from that installation to a known directory:
   ```bash
   mkdir -p ~/citus-libs/17/v13.2.0
   cp /path/to/old/citus.so ~/citus-libs/17/v13.2.0/
   ```
3. Install the current (HEAD) version of Citus:
   ```bash
   make install -j9
   ```

#### Example commands

```bash
# Test with only the SQL extension version pinned to N-1 on all nodes
CITUSVERSION=13.2-1 N1MODE=all make -C src/test/regress check-minimal

# Test with both the library and extension version pinned to N-1 on worker only
CITUSLIBDIR=~/citus-libs/18/v14.0 CITUSVERSION=14.0-1 N1MODE=workeronly make -C src/test/regress check-minimal

# Run a full schedule with coordinator at N-1
CITUSLIBDIR=~/citus-libs/18/v14.0 CITUSVERSION=14.0-1 N1MODE=coordinatoronly make -C src/test/regress check-multi-1

# Run a single test using run_test.py
CITUSLIBDIR=~/citus-libs/18/v14.0 CITUSVERSION=14.0-1 N1MODE=workeronly src/test/regress/citus_tests/run_test.py check_mx
```

# Regression test best practices

* Instead of connecting to different nodes to check catalog tables, should use `run_command_on_all_nodes()` because it's faster than keep disconnecting / connecting to different nodes.

* Tests should **define functions** for repetitive actions, e.g., by wrapping usual queries used to check catalog tables.
  If the function is presumed to be used by other tests in future, then the function needs to defined in `multi_test_helpers.sql`.

* If you're adding a new file, consider using `src/test/regress/bin/create_test.py your_new_test_name` to create the file. Or if you want to manually create it, make sure that your test file creates a schema and that it drops the schema at the end of the test to make sure that it doesn't leak any objects behind. See which lines `src/test/regress/bin/create_test.py` adds to the test file to understand what you need to do.

  For the object that are not bound to a schema, make sure to drop them at the end of the test too, such as databases and roles.
