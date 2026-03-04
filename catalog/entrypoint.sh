#!/bin/bash
if [ -n "$S3_ENDPOINT" ]; then
    export AWS_ENDPOINT_URL="$S3_ENDPOINT"
fi
exec /opt/jboss/container/java/run/run-java.sh
