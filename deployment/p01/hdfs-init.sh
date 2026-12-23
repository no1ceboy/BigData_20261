#!/bin/sh
set -eu
# Scope is the newly created P01 test volume, not a developer/production directory.
chown -R "$(id -u hadoop):$(id -g hadoop)" /tmp/f02-hdfs
exec runuser -u hadoop -- sh /p01-hdfs.sh
