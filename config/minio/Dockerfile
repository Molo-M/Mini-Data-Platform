# MinIO stopped publishing free images (Docker Hub in 2025, quay.io in 2026),
# so this uses Chainguard's build of MinIO. Chainguard only offers the
# "latest" tag for free, so it can't be pinned to a version here.

# Stage 1: make an empty /data folder (the Chainguard image has no shell to do it).
FROM busybox:1.37 AS prep
RUN mkdir -p /out/data

# Stage 2: the MinIO image. It runs as a non-root user (ID 65532), so /data must
# belong to that user, or MinIO can't write to the volume mounted there.
# hadolint ignore=DL3007
FROM cgr.dev/chainguard/minio:latest
COPY --from=prep --chown=65532:65532 /out/ /
