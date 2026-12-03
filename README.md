ConsistentHash-Scala
====================

ConsistentHash algorithm for Scala

## Build and test

Use JDK 7 and sbt 0.13.5, which is pinned in `project/build.properties`.
The archived HTTPS dependency repositories are recorded in
`project/repositories`. Run the full build from the repository root:

```sh
sbt -Dsbt.override.build.repos=true -Dsbt.repository.config=project/repositories clean compile test
```

sbt caches the JDK-independent dependencies in its normal Ivy cache. The first
build needs access to the repositories above. A later build can reuse that cache.
