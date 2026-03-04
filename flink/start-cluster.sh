#!/bin/bash

echo "Starting Flink application mode cluster (JobManager + TaskManager)"

"$FLINK_HOME/bin/standalone-job.sh" start-foreground \
  --job-classname org.example.DynamicIcebergSinkJob &
JM_PID=$!

"$FLINK_HOME/bin/taskmanager.sh" start-foreground &
TM_PID=$!

trap "kill $JM_PID $TM_PID 2>/dev/null; wait; exit" SIGTERM SIGINT

wait -n $JM_PID $TM_PID 2>/dev/null || true
EXIT_CODE=$?

kill $JM_PID $TM_PID 2>/dev/null || true
wait 2>/dev/null || true

exit $EXIT_CODE
