#!/bin/bash

checks-githubactions-checkruns2 \
  getsentry/conduit \
  "${GO_REVISION_CONDUIT_REPO}" \
  "Required checks" \
  "build-all-amd64" \
  "build-all-arm64" \
  --timeout-mins=10
