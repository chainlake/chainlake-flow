# SeaweedFS binary image (built from official GitHub release).
#
# The image is ~220MB and contains only the static `weed` binary on scratch.
# SeaweedFS publishes prebuilt linux_amd64 tarballs, so no compiler is needed.
ARG SEAWEED_VERSION=4.56

FROM alpine:3.21 AS dl
ARG SEAWEED_VERSION
RUN apk add --no-cache curl \
    && curl -sSL -o /tmp/weed.tar.gz \
        https://github.com/seaweedfs/seaweedfs/releases/download/${SEAWEED_VERSION}/linux_amd64.tar.gz \
    && tar xzf /tmp/weed.tar.gz -C /tmp weed \
    && chmod +x /tmp/weed

FROM scratch
COPY --from=dl /tmp/weed /weed
EXPOSE 8333 9333 8080 8888 19333
ENTRYPOINT ["/weed"]
