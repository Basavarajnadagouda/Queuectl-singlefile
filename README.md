# QueueCTL — CLI-Based Background Job Queue (Python)

`QueueCTL` is a lightweight but production-style **background job queue system** built entirely in a **single Python file (`queuectl.py`)**.

It supports multiple workers, retries with exponential backoff, a Dead Letter Queue (DLQ), persistent SQLite storage, configuration management, and a clean CLI interface — exactly as required for the **QueueCTL Backend Developer Internship Assignment**.

---

#  Features

###  Background Job Processing  
Execute shell commands such as:
echo "Hello"
sleep 2
python script.py

python
Copy code

###  Multiple Worker Threads  
Run any number of workers concurrently.

###  Automatic Retries + Exponential Backoff  
If a job fails:
delay = backoff_base ^ attempts

shell
Copy code

###  Dead Letter Queue (DLQ)  
Jobs that exceed retry limits automatically move to DLQ.

###  Durable Persistence  
All jobs, logs, retries, DLQ states survive restarts – stored in `queuectl.db` (SQLite).

###  Clean CLI Tool  
enqueue
worker start / stop
status
list
dlq list / retry
config show / set

yaml
Copy code

###  Graceful Shutdown  
Workers finish the current job, then exit safely.

###  Zero Dependencies (pure Python stdlib)
Only SQLite, threading, and subprocess are used internally.

---

#  Installation & Setup

### 1. Clone the repository
```bash
git clone <your_repo_url>
cd queuectl
2. Install requirements
(Only click is optional — the script itself works without dependencies.)

bash
Copy code
pip install -r requirements.txt
3. Run the CLI
Use python to run commands:

bash
Copy code
python queuectl.py <command>
 CLI Usage
➤ Enqueue a job
bash
Copy code
python queuectl.py enqueue '{"id":"job1","command":"echo Hello","max_retries":3}'
Or simply:

bash
Copy code
python queuectl.py enqueue "sleep 2 && echo done"
➤ Start Workers
Start 2 workers:

bash
Copy code
python queuectl.py worker start --count 2
Workers run in the foreground and start picking jobs immediately.

➤ Stop Workers Gracefully
From a new terminal:

bash
Copy code
python queuectl.py worker stop
Workers finish the current job before stopping.

➤ Show System Status
bash
Copy code
python queuectl.py status
Example:

makefile
Copy code
pending: 2
processing: 1
completed: 5
dead: 1
➤ List Jobs
List pending jobs:

bash
Copy code
python queuectl.py list --state pending
List all:

bash
Copy code
python queuectl.py list
➤ Dead Letter Queue Commands
List DLQ jobs:
bash
Copy code
python queuectl.py dlq list
Retry a DLQ job:
bash
Copy code
python queuectl.py dlq retry job1
➤ Config Management
Show current config:

bash
Copy code
python queuectl.py config show
Set new values:

bash
Copy code
python queuectl.py config set max_retries 5
python queuectl.py config set backoff_base 3
Available configs:

max_retries

backoff_base

worker_poll_interval