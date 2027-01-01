# Contributing to Olly

For anything bigger than a fix, open an issue first, so we can agree on what it should do.

## Build and test

You need Java 25 and Docker, which some tests use to start PostgreSQL, Valkey and Kafka.

```sh
./gradlew bootRun         # run Olly on http://localhost:8080
./gradlew test --tests '*TallyFeedTests'
./gradlew spotlessApply   # format the code
./gradlew build           # check the format and run the tests
```

Some tests need a running Olly:

- [`clients/typescript`](clients/typescript/README.md) tests the TypeScript client. With Node.js 22, run `npm ci && npm test` there.
- `./gradlew clusterTest` breaks parts of the [Compose cluster](README.md#running-in-cluster-mode) and checks that Olly recovers.
- [`load`](load/README.md) has load tests. Run them before and after a change that could make Olly slower.

A test should fail without your change, and check what a user of the code can see instead of how it works inside.

## Where things are

Each package directly in `io.github.ykisana.olly` is a [Spring Modulith](https://docs.spring.io/spring-modulith/reference/) module, described in its `package-info.java`.
A module can only use what another one has in its top package or in a package marked `@NamedInterface`. `ModularityTests` checks this, and draws the modules in `build/spring-modulith-docs`.

[docs/adr](docs/adr/README.md) says why Olly works the way it does.
If a change goes against one of those decisions or makes a new one, add a record to the same pull request.

## Changing the API

[docs/contracts](docs/contracts) has what clients can rely on. If you change the REST API, `OpenApiContractTests` fails until you copy the new document there:

```sh
cp build/openapi.json docs/contracts/openapi.json
```

CI compares the REST and GraphQL APIs with the ones of the branch your pull request goes into. For a change that breaks clients, put a `!` before the colon in its title, as in `feat!: remove the old results`.
Say in the description what clients have to do.

Changes to the database follow the [rules for migrations](src/main/resources/db/migration/README.md).

## Pull requests

- Do one thing in each pull request, and say why it's needed.
- Give it a title like `fix: count a changed vote once`, with one of the [conventional types](https://www.conventionalcommits.org/en/v1.0.0/): `feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `build`, `ci` or `chore`. The title becomes the message of the commit on `main`.

## Releases

To release what's on `main`, push a tag with the version:

```sh
git fetch origin
git tag v1.2.3 origin/main
git push origin v1.2.3
```

[release.yml](.github/workflows/release.yml) then publishes the image for x86 and Arm as `ghcr.io/ykisana/olly:1.2.3`, and as `:latest` if no version is higher, and writes the release notes from the titles of the pull requests.
GitHub keeps the package of the first release private until you [make it public](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility#configuring-visibility-of-packages-for-your-personal-account).
