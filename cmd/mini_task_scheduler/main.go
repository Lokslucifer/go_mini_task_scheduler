package main

import (
	"context"
	"fmt"
	"mini_task_scheduler/task_scheduler"
	"sync"
	"time"
)

func main() {
	tasks := make(chan taskscheduler.Task)
	results := make(chan string, 10)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scheduler := taskscheduler.NewTaskScheduler(ctx, 3, tasks, results)


	var wg sync.WaitGroup;
	wg.Add(1);
	// Start scheduler
	go scheduler.Start();

	// Send tasks
	go func() {
		for i := 1; i <= 5; i++ {
			id := i

			task := taskscheduler.NewTask(
				context.Background(),
				fmt.Sprintf("task-%d", id),
				func() error {
				

					// simulate work
					time.Sleep(500 * time.Millisecond)

					// simulate failure for some tasks
					if id%2 == 0 {
						return fmt.Errorf("failed task")
					}
					return nil
				},
			)

			tasks <- task
		}

		close(tasks) // IMPORTANT
	}()

	// Read results

	for res := range results {
		fmt.Println("Result:", res)
	}
	

}