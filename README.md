ConsistentHash-Scala
====================

ConsistentHash algorithm for Scala

## Build and test

From a Linux x86-64 checkout with Python 3.8+, curl, tar, and system CA certificates, run this command.

```sh
./scripts/test
```

The runner downloads and verifies the pinned Zulu JDK 7u352 and sbt 0.13.5 launcher, then runs `clean compile test` with Scala 2.10.0. The archived dependency repositories are listed in [project/repositories](project/repositories). The first run needs HTTPS access.

### Reuse the build cache

The runner keeps the JDK, launcher, sbt boot files and Ivy dependencies in `.build-cache/`. Set `SCALA_BUILD_CACHE` to use a persistent directory instead. To prepare a fresh worker for the same revision, save the cache after a successful run and restore it in the new checkout.

```sh
# On the machine with the passing build (using the default cache path)
tar --exclude='*.lock' --exclude='update.log' -czf ../consistenthash-scala-build-cache.tar.gz -C .build-cache .

# On the new Linux x86-64 worker, with that archive available
mkdir -p .build-cache
tar -xzf ../consistenthash-scala-build-cache.tar.gz -C .build-cache
./scripts/test --offline
```

Offline mode uses local dependency resolution and rebuilds the project from source. Refresh the cache with a successful online run after changing dependency or toolchain versions. Keep the archive with your build artifacts.
