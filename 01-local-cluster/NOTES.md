JobManager receives the job graph from the client and schedules tasks to run on TaskManagers. It also handles checkpointing, recovery, and coordination of distributed execution.

TaskManager is responsible for executing the tasks assigned by the JobManager. It manages the task slots, executes the tasks, and reports back to the JobManager with the status of the tasks.

A "slot" (task slot) is a unit of resource allocation in Flink. Each TaskManager has a certain number of slots, and each slot can run one task at a time. The number of slots determines how many tasks can be executed concurrently on a TaskManager.

A screenshot of the job graph

![img.png](img.png)