### Notes:

**What happens between env.execute() and the job running on a TaskManager?**

   The job enters the 'created' state.

   After some time, it gets scheduled, and are allocated resources. 

**What states does a job go through in its lifecycle (created, running, finished, failed, canceled)?**

   Created:  one of the earliest state it enters

   Running:  when it is doing its responsibility

   Finished:  when the data is finite, it enters this state when all data have been processed

   Failed:  when it fails for some reason

   Canceled:  when it is canceled by the user

### Additional Notes

**What execute() does**

   Nothing happens until it is called.  All before it, sets it up.  All before it, are only used or executed when execute() is called.

**How running in the IDE differs from running on the cluster**

    Dependencies

        All dependencies available in the ide, are available to the job.

        The dependencies available in the cluster, are only the flink runtime libraries in it, and everything included in the job jar.
 
    Slots/Threads

        The ide gives as much thread it can give, around up to the number of cores of the machine.

        The number of slots is specified in the cluster.