#!/bin/bash
set -e

# Usage:
#   Local        : ./build.sh
#   Push to Hub  : REGISTRY=yourdockerhubuser ./build.sh

IMAGE="advdaba-loader"
TAG="${TAG:-latest}"

if [ -n "$REGISTRY" ]; then
    FULL="${REGISTRY}/${IMAGE}:${TAG}"
else
    FULL="${IMAGE}:${TAG}"
fi

echo ">>> Building $FULL"
docker build -t "$FULL" ./loader

if [ -n "$REGISTRY" ]; then
    echo ">>> Pushing $FULL"
    docker push "$FULL"
    echo ">>> Done. Update k8s/loader-job.yaml image: to $FULL"
fi

echo ">>> Build complete: $FULL"
