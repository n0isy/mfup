# Testing

The repository uses the same HTTP contract and browser scenarios for Node and Python. Tests fall into a fast tier and expensive suites:

| Tier      | Contents                                                                               | Where it runs                                                        |
| --------- | -------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| Fast      | `tests/unit`, `server/tests` and `scripts/tests`: local processes, simulated time      | [ci.yml](../.github/workflows/ci.yml) on every push and pull request |
| Load      | `tests/load`, `server/tests/load` (pytest marker `load`): one million files, 100000 nodes | [expensive.yml](../.github/workflows/expensive.yml)                  |
| Browsers  | Playwright protocol and example scenarios for both backends                            | expensive.yml                                                        |
| Storage   | Real filesystem scenarios in Linux Docker                                              | expensive.yml                                                        |
| Packaging | npm and Python distributions installed into consumer projects, registry downloads      | expensive.yml                                                        |

Expensive suites do not run on push. They run by manual dispatch of expensive.yml (`suites`: `all` or a list of browsers, storage, packaging, load) and on every release, which requires all of them.

## Fast tier

Use Node 22.13+ and Python 3.10+:

```bash
npm ci --no-audit --no-fund
npm run build
npm test
python -m pip install ./server/mfup-core './server/mfup-fastapi[dev]'
python -m pytest -q -m "not load"
```

The tier is selected by category: vitest includes `tests/unit` and `tests/load`, and load tests skip themselves; pytest collects `server/tests` and `scripts/tests` (`pytest.ini`) and CI deselects the `load` marker. A new test in these directories joins CI automatically. CI runs the tier on Linux, Windows and macOS with Node 22.13/Python 3.10 and Node 24/Python 3.12. Each test step has a 10-minute budget (`timeout-minutes`); vitest stops a single test after 5 seconds.

Fast tests do not wait for real time. Client and server code receive a clock; tests pass the manual clock from `tests/support` or `server/tests/support.py` and advance it, so ten hours of retries, expiry and backoff complete immediately. Storage faults come from injected file operations and a test-owned SQLite connection with a page quota. Test servers open SQLite with `PRAGMA synchronous=OFF`: writes reach the operating system without a device flush per commit, which costs tens of milliseconds on Windows; power loss is not part of these tests. Shared helpers live in `tests/support/` and `server/tests/support.py` with `conftest.py`.

## Load

```bash
MFUP_LOAD=1 npm run test:load
MFUP_LOAD=1 python -m pytest -q -m load
```

Without `MFUP_LOAD=1` these tests are reported as skipped with the command that enables them. The fast tier keeps the stream scenarios at a smaller scale (40 files with `maxReady: 16`) and a 12-file inventory read through the published page and its cursor. The 256-path page cap, a non-null `publishedNext` and publishing more than 256 files across a page boundary are exercised only by the load tier, because every published entry needs a real staged file.

## Browsers

```bash
npx playwright install --with-deps chromium firefox webkit chrome msedge
```

Linux/macOS:

```bash
MFUP_EXTENDED=1 npm run test:e2e
MFUP_EXTENDED=1 MFUP_BACKEND=python PYTHON_BIN=python npm run test:e2e
MFUP_EXTENDED=1 npm run test:examples
MFUP_EXTENDED=1 MFUP_BACKEND=python PYTHON_BIN=python npm run test:examples
```

On PowerShell, set environment variables separately, for example `$env:MFUP_EXTENDED = '1'` and `$env:MFUP_BACKEND = 'python'`, then run the same npm commands.

Protocol tests use local ports 20063–20065; example tests use 20067–20068. Supervisors start and stop the required backends. Data is under ignored `.tmp/` directories. PYTHON_BIN selects the Python interpreter. Without MFUP_EXTENDED, projects are Chromium, Firefox and WebKit; with it they also include installed Chrome/Edge, Pixel 7 and iPhone 13 emulation. Failed browser tests are not retried. Browser scenarios wait for a session or page condition with an explicit limit; running out of time fails the test.

## Coverage

- A stream of one million File objects without a consumer list, the 10000-record bound and retry of a retained stream (load tier; scaled in the fast tier).
- Virtual ten-hour recovery with 1000 retries, including failed receipt probes.
- Metadata-only early mapping, a question before the manifest finishes mapping and cancellation during a callback.
- A 100000-node SQLite inventory and published pages capped at 256 paths (load tier; the fast tier reads a small inventory through the page cursor).

- Bounded incremental enumeration, empty directories, grouped files and six active requests.
- Native File/Blob payloads without application arrayBuffer reads; exact published bytes.
- Long POST upload events before receipts, pause/resume and confirmation counters.
- Truncated requests, lost receipts, retransmission decisions, epochs and range validation.
- Restart, retained metadata, mapping plans and partial publication recovery.
- One overwrite permission, approval/cancellation during and after reception, concurrent cancellation and late responses.
- Application cookies, own-file listing/download, roots and extension hooks through installed packages.
- Quotas, path/case collisions, coordinated sweeping and a single database owner.
- Processing failure, explicit retry, server/client publication policy and callback cancellation.
- Release scripts: artifact source validation and the registry installation deadline.

Real filesystem cases use Linux Docker: `npm run test:storage`. Unprivileged containers exercise a full 4 MiB tmpfs, a read-only mount and denied write access. Tests restore space and verify resumed content. SQLite FULL is exercised with a page limit. EIO handling and an interrupted publication use injected file-operation failures. Hardware faults, power loss and physical mobile devices are not simulated by these checks.

Playwright Firefox is an automation build. WebKit testing and iPhone emulation do not establish behavior in installed Safari or on a physical iPhone. See [Playwright browsers](https://playwright.dev/docs/browsers).

## Distribution checks

`npm run pack:check` builds tarballs, installs them into a temporary project, checks archive contents and runs a copied consumer example. Python wheels are installed before running `python scripts/pack-python-check.py`; wheel and sdist metadata is checked with twine. `scripts/check-artifacts.py` enforces distribution file allowlists and checks for credential-like strings and Cyrillic outside translated README files. Test support code is outside the package directories and is not shipped.

In expensive.yml the npm packaging matrix covers Node 22.13/Python 3.10 and Node 24/Python 3.12 on all three operating systems; Python packaging runs on Linux. The browser matrix covers both backends and seven browser configurations on each OS. The load suite runs on Linux with both runtime pairs. Logs, traces and screenshots are retained as CI artifacts. npm audit is not part of this test suite.

[Russian](ru/TESTING.md)
