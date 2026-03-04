#!/bin/bash

echo "Starting Flink session cluster (JobManager + TaskManager)"

"$FLINK_HOME/bin/jobmanager.sh" start-foreground &
JM_PID=$!

"$FLINK_HOME/bin/taskmanager.sh" start-foreground &
TM_PID=$!

trap "kill $JM_PID $TM_PID 2>/dev/null; wait; exit" SIGTERM SIGINT

wait -n $JM_PID $TM_PID 2>/dev/null || true
EXIT_CODE=$?

kill $JM_PID $TM_PID 2>/dev/null || true
wait 2>/dev/null || true

exit $EXIT_CODE
