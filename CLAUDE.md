# CLAUDE.md — drools-ansible-rulebook-integration

## Project Type

**Type:** java

## Overview

Integration layer allowing Ansible Rulebook to use Drools as a rule engine. Drools can be invoked via REST API or natively through jpy. This is the 1.0.x branch.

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

See [`Development_Notes.md`](Development_Notes.md) for details.

## Release

See [`docs/Release_Procedure_1.0.x.md`](docs/Release_Procedure_1.0.x.md) for release procedure.
