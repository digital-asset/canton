This directory contains Dockerfiles for Canton's CI images.

## Updating the query-stats Postgres image

After changing `Dockerfile.query-stats-postgres`, push the changes to a non-main branch and run:

```shell
gh workflow run manual_update_query_stats_postgres_image.yml -R <repository> --ref <branch>
```

The workflow builds only `digitalasset/query-stats-postgres` for `linux/amd64`.
Its tag is `17-<hash>`, where `<hash>` is the first 12 hexadecimal characters of the
Dockerfile's SHA-256, matching the CircleCI tag scheme. The workflow always builds and
publishes the image, so rerunning it can overwrite an existing tag with an updated
`postgres:17` base image. It then updates the pin in
`.github/actions/utils/postgres/start_postgres_container/action.yml` and pushes a commit
to the selected branch. It does not create a pull request or dispatch CI.
If the pin is unchanged, it does not create a commit. Create a pull request to run normal PR CI.
If a pull request already exists, workflows triggered by the `GITHUB_TOKEN` push may require
approval from a repository user with write access.
Main and tags are not supported. A concurrent branch update causes the push to fail
rather than overwrite that update.

The workflow requires `DOCKERHUB_USERNAME` and `DOCKERHUB_PASSWORD` secrets with push
access to `digitalasset/query-stats-postgres`. It uses `GITHUB_TOKEN` with
`contents: write` to push the pin update. Branch rules must allow the push.
No PAT or additional environment is required.

The workflow does not build `canton-build`, prepare a Nix archive, or update CircleCI.

## Legacy CircleCI build image

After any changes are made to [Dockerfile.canton-build](./Dockerfile.canton-build), a new version will
need to be published to Digital Asset's `canton-build` repository on docker hub.
This is done through running the `manual_update_canton_build_docker_image` on CI.

`manual_update_canton_build_docker_image` runs the `update-build-image.sh` script which will:
 - Hash the content of the `Dockerfile` 
 - Use these values to create a label for the new `canton-build` docker container
   - This allows us to push this image to Dockerhub without disrupting builds of other branches
   - Otherwise if we pushed `latest` and all branches were using this, suddenly all builds would use this container despite our changes not being reviewed or merged
 - Build the new `canton-build` container supplying the Daml SDK version as a build arg so the image and `sbt` project will have a matching version
 - Push the new image to [Dockerhub](https://cloud.docker.com/u/digitalasset/repository/docker/digitalasset/canton-build)
 - Update the [CircleCI config](../.circleci/config.yml) on this branch to use the newly created `canton-build` image by updating the tag
