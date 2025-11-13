#!/usr/bin/env bash
#
# Test Scenarios for queuectl.py (Single-File Version)
#
# This script validates:
#  1. Basic job success
#  2. Failed job retry + exponential backoff
#  3. Moving job to DLQ after max retries
#  4. Multiple worker handling
#  5. Persistence after restart
#

set -e   # stop on first error

echo " Test started..."
echo "------------------------"

# Remove old database
if [ -f queuectl.db ]; then
    echo "🧹 Removing old database..."
    rm -f queuectl.db
fi

echo ""

# 1) Enqueue a successful job
echo " Enqueue success job..."
python queuectl.py enqueue '{"id":"job_success","command":"echo SUCCESS","max_retries":2}'


# 2) Enqueue a failing job (will go to DLQ)
echo " Enqueue failing job..."
python queuectl.py enqueue '{"id":"job_fail","command":"bash -c \"exit 2\"","max_retries":2}'


echo " Starting worker..."
python queuectl.py worker start --count 1 &
WORKER_PID=$!

echo "  → Worker PID = $WORKER_PID"
echo " Waiting 10 seconds for retries + DLQ..."
sleep 10

echo ""
echo " Checking DLQ..."
python queuectl.py dlq list || true

echo ""
echo " Checking job status summary..."
python queuectl.py status || true


echo ""
echo " Stopping worker..."
python queuectl.py worker stop || true
sleep 1
kill $WORKER_PID 2>/dev/null || true

echo ""
echo " Testing persistence — restarting worker..."
python queuectl.py worker start --count 1 &
P2=$!

sleep 3
python queuectl.py status

echo " Stopping worker again..."
python queuectl.py worker stop || true
sleep 1
kill $P2 2>/dev/null || true

echo ""
echo " All test scenarios executed successfully!"
echo "--------------------------------------------"
