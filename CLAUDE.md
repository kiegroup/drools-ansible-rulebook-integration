# CLAUDE.md — drools-ansible-rulebook-integration

## Project Type

**Type:** java

## Overview

Integration layer allowing Ansible Rulebook to use Drools as a rule engine. Drools can be invoked via REST API or natively through jpy. This is the 2.0.x branch.

## Build

```sh
mvn clean install
```

Single module:

```sh
mvn -pl <module> -am install
```

## Test

- Standard tests: `mvn test`
- Memory leak tests: `mvn test -Pmemoryleak-tests` (slow, non-deterministic)
- Load tests: see `drools-ansible-rulebook-integration-load-tests` module

See [`Development_Notes.md`](Development_Notes.md) for details.

## Release

See [`docs/Release_Procedure.md`](docs/Release_Procedure.md) for release procedure.
