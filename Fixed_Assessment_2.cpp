// Compile:
//   g++ -std=c++17 -Wall -Wextra -pthread Fixed_Assessment_2.cpp -o process_pipeline_fixed


#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <mutex>
#include <random>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace std;

const char* TASK_FIFO   = "/tmp/task_dispatch_fifo";
const char* RESULT_FIFO = "/tmp/task_result_fifo";

const int NUM_CHILDREN = 3;
const int THREADS_PER_CHILD = 3;
const int TASKS_PER_CHILD = 20; 

struct Statistics
{
    int processed = 0;
    int successful = 0;
    int failed = 0;

    mutex mtx;

    //Fix #1 Mutex lock to prevent race conditions when incrementing 
    void recordSuccess()
    {
        lock_guard<mutex> lock(mtx);
        processed++;
        successful++;
    }

    void recordFailure()
    {
        lock_guard<mutex> lock(mtx);
        processed++;
        failed++;
    }
};

struct Task
{
    int id;
    int value;
};

Statistics statistics;

vector<Task> taskBuffer;

mutex taskBufferMutex; //Mutex to be inherited by child processes and used by worker threads 
                       //to prevent simultaneous access to the taskBuffer

bool running = true;

void worker(int workerId)
{
    while (running)
    {
        Task task;
        //Fix #2 Mutex lock wrapping taskBuffer access to protect shared resource 
        {
            lock_guard<mutex> lock(taskBufferMutex);
            if (taskBuffer.empty())
            {
                this_thread::sleep_for(
                    chrono::milliseconds(10)
                );

                continue;
            }
        
            task = taskBuffer.back();

            taskBuffer.pop_back();

        }


        cout << "[PID " << getpid()
             << "] worker " << workerId
             << " processing task "
             << task.id << endl;

        this_thread::sleep_for(
            chrono::milliseconds(
                20 + rand() % 100
            )
        );

        if (task.value % 7 == 0)
        {
            statistics.recordFailure();
        }
        else
        {
            statistics.recordSuccess();
        }
    }
}


void childProcess(int childNumber)
{
    cout << "[CHILD] starting child "
         << childNumber
         << " PID=" << getpid()
         << endl;

    int fd = open(TASK_FIFO, O_RDONLY);

    if (fd == -1)
    {
        perror("open TASK_FIFO");
        exit(1);
    }

    for (int i = 0; i < TASKS_PER_CHILD; ++i)
    {
        Task task;

        ssize_t result = read(
            fd,
            &task,
            sizeof(Task)
        );

        if (result <= 0)
        {
            break;
        }

        taskBuffer.push_back(task);
    }

    close(fd);

    vector<thread> workers;

    for (int i = 0; i < THREADS_PER_CHILD; ++i)
    {
        workers.emplace_back(
            worker,
            i
        );
    }

    this_thread::sleep_for(
        chrono::seconds(2)
    );

    running = false;

    for (auto& t : workers)
    {
        t.join();
    }

    cout << "[CHILD] PID=" << getpid()
         << " processed="
         << statistics.processed
         << " successful="
         << statistics.successful
         << " failed="
         << statistics.failed
         << endl;

    exit(0);
}

void parentProcess()
{
    cout << "[PARENT] PID="
         << getpid()
         << endl;

    unlink(TASK_FIFO);
    unlink(RESULT_FIFO);

    if (mkfifo(TASK_FIFO, 0666) == -1)
    {
        perror("mkfifo TASK_FIFO");
        exit(1);
    }

    if (mkfifo(RESULT_FIFO, 0666) == -1)
    {
        perror("mkfifo RESULT_FIFO");
        exit(1);
    }

    vector<pid_t> children;

    for (int i = 0; i < NUM_CHILDREN; ++i)
    {
        pid_t pid = fork();

        if (pid == -1)
        {
            perror("fork");
            exit(1);
        }

        if (pid == 0)
        {
            childProcess(i + 1);
        }

        children.push_back(pid);
    }

    cout << "[PARENT] created "
         << children.size()
         << " children"
         << endl;


    int fd = open(
        TASK_FIFO,
        O_WRONLY
    );

    if (fd == -1)
    {
        perror("open TASK_FIFO");
        exit(1);
    }

    int taskId = 1;

    for (int i = 0;
         i < NUM_CHILDREN * TASKS_PER_CHILD;
         ++i)
    {
        Task task;

        task.id = taskId++;
        task.value = 1 + rand() % 100;

        write(
            fd,
            &task,
            sizeof(Task)
        );

        cout << "[PARENT] sent task "
             << task.id
             << endl;
    }

    close(fd);


    for (pid_t pid : children)
    {
        int status;

        waitpid(
            pid,
            &status,
            0
        );

        cout << "[PARENT] child "
             << pid
             << " finished"
             << endl;
    }

    unlink(TASK_FIFO);
    unlink(RESULT_FIFO);

    cout << "[PARENT] finished"
         << endl;
}

int main()
{
    srand(time(nullptr));

    parentProcess();

    return 0;
}
