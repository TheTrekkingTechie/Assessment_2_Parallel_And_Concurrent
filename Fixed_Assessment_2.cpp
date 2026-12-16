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
#include <semaphore.h> //To use in fix #4 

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


void worker(int workerId)
{
    //Fix #3 Fix time-dependent thread termination caused by running flag. 
    while (true)
    {
        Task task;
        //Fix #2 Mutex lock wrapping taskBuffer access to protect shared resource 
        {
            lock_guard<mutex> lock(taskBufferMutex);
            if (taskBuffer.empty())
            {
                
                break;
                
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


void childProcess(int childNumber, sem_t* readySem)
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

    sem_post(readySem); //Increment semaphore before reading to signal successful opening of FIFO and ready to read
    sem_close(readySem); 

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

    for (auto& t : workers)
    {
        t.join();
    }

    //Fix #6 Use RESULT_FIFO to send final statistics to parent process
    int results[3] = {statistics.processed, statistics.successful, statistics.failed};

    //Open RESULT_FIFO for writing
    int resultFd = open(RESULT_FIFO, O_WRONLY);
    if (resultFd == -1)
    {
        perror("open RESULT_FIFO");
        exit(1);
    }

    //Write stats to RESULT_FIFO
    if (write(resultFd, results, sizeof(results)) == -1)
    {
        perror("RESULT_FIFO write");
    }

    close(resultFd); 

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

    //Fix #4 Creating semaphore for child processes to signal ready to read
    sem_t* readySem = sem_open("/readySem", O_CREAT | O_EXCL, 0600, 0);
    //check semaphore was created successfully
    if (readySem == SEM_FAILED)
    {
        perror("sem_open");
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
            childProcess(i + 1, readySem); //Pass semaphore to child process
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

    //Wait for all child processes to signal ready to read before sending tasks.
    //Loop exits after receiving a sem_post from each child process 
    for (int i = 0; i < NUM_CHILDREN; ++i)
    {
        sem_wait(readySem); //if semaphore value is 0, sem_wait will block until a child process increments it with sem_post
    }
    sem_close(readySem); 

    int taskId = 1;

    for (int i = 0;
         i < NUM_CHILDREN * TASKS_PER_CHILD;
         ++i)
    {
        Task task;

        task.id = taskId++;
        task.value = 1 + rand() % 100;

        //Fix #5 Added error handling for write() 
        if(write(fd, &task, sizeof(Task)) == -1)
        {
            perror("TASK_FIFO write");
        }

        cout << "[PARENT] sent task "
             << task.id
             << endl;
    }

    close(fd); //Sends EOF to readers (child processes)

    int resultFd = open(RESULT_FIFO, O_RDONLY); //Open RESULT_FIFO for reading
    if (resultFd == -1)
    {
        perror("open RESULT_FIFO");
        exit(1);
    }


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

    //loop NUM_CHILDREN times to read results array from each child process
    for (int i = 0; i < NUM_CHILDREN; ++i)
    {
        int results[3];

        ssize_t result = read(resultFd, results, sizeof(results));

        //Check read successful and expected number of bytes read
        if (result == sizeof(results))
        {
        statistics.processed += results[0];
        statistics.successful += results[1];
        statistics.failed += results[2];

        }
        
    }
    close(resultFd);

    //Display overall statistics
    cout << "[PARENT] Overall statistics: "
         << " processed="
         << statistics.processed
         << " successful="
         << statistics.successful
         << " failed="
         << statistics.failed
         << endl;

    unlink(TASK_FIFO);
    unlink(RESULT_FIFO);
    sem_unlink("/readySem");

    cout << "[PARENT] finished"
         << endl;
}

int main()
{
    srand(time(nullptr));

    parentProcess();

    return 0;
}
