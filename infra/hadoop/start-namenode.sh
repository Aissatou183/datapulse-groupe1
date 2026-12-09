#!/bin/bash
set -e
# Formatage au tout premier démarrage uniquement
[ -d /data/name/current ] || hdfs namenode -format -nonInteractive
exec hdfs namenode
