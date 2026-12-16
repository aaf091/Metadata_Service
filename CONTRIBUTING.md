# Contributing

Thanks for your interest! Bug reports, ideas, docs fixes and code are all welcome.

## Getting started

You need JDK 21 and Maven 3.9 or later.

```bash
git clone https://github.com/aaf091/Metadata_Service.git
cd Metadata_Service
mvn verify          # build and run all tests (takes a few seconds)
java -jar target/metadata-service.jar --data-dir ./data   # run the server
```

The [README](README.md) explains the architecture and how persistence works. Good places to start reading the code:

| File | What's in it |
|---|---|
| `MetadataService.java` | Routing, versions, conditional writes, listing, changing shards |
| `DiskStore.java` | Write-ahead log, snapshots and crash recovery |
| `ConsistentHashRing.java` | The hash ring |
| `http/HttpApi.java` | HTTP endpoints |

## Finding something to work on

Look for issues labelled [`good first issue`](https://github.com/aaf091/Metadata_Service/labels/good%20first%20issue) or [`help wanted`](https://github.com/aaf091/Metadata_Service/labels/help%20wanted). If you want to build something bigger, please open an issue first so we can agree on the approach before you spend time on it.

## Making a change

1. Fork the repo and create a branch from `main`.
2. Keep the change focused: one fix or feature per pull request.
3. Add or update tests. Concurrency and recovery code especially need tests that would fail without your change.
4. Run `mvn verify` and make sure it passes.
5. Update the README if you change the HTTP API, command-line flags or on-disk format.
6. Open a pull request and fill in the template.

## Ground rules

- **No runtime dependencies.** The project only uses the JDK; test-only dependencies (JUnit) are fine.
- **Don't break the on-disk format silently.** If a change to `DiskStore` means old data files can't be read, bump the file magic and say so in the pull request.
- **Match the existing style:** small classes, clear names, and comments that explain *why* rather than *what*.

## Reporting bugs

Use the bug report template. A failing test or a short list of `curl` commands that reproduces the problem is the most helpful thing you can include.
