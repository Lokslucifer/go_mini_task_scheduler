package taskscheduler

import (
	"context"
	"fmt"
	"sync"
)

type Task struct {
	ctx        context.Context
	id         string
	task       func() error
	retryCount int
}

func NewTask(ctx context.Context,id string,task func()error)(Task){
	return Task{
		ctx: ctx,
		id:id,
		task: task,
		retryCount: 0,
	}
}

type TaskScheduler struct {
	failed        chan Task
	tasks         <-chan Task
	result        chan string
	ctx           context.Context
	workersCount  int
	maxRetryCount int
}

func NewTaskScheduler(
	ctx context.Context,
	workersCount int,
	tasks <-chan Task,
	result chan string,
) *TaskScheduler {
	return &TaskScheduler{
		failed:        make(chan Task, workersCount),
		tasks:         tasks,
		result:        result,
		ctx:           ctx,
		workersCount:  workersCount,
		maxRetryCount: 3,
	}
}

func (t *TaskScheduler) Start() {
	defer close(t.result)
	var wg sync.WaitGroup

	for i := 0; i < t.workersCount; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				select {
				case task, ok := <-t.tasks:
					if !ok {
						// tasks channel is closed → stop worker
						return
					}
					t.handleTask(task);

				case task := <-t.failed:
					t.handleTask(task)

				case <-t.ctx.Done():
					return
				}
			}
		}()
	}

	wg.Wait()
}

func (t *TaskScheduler) handleTask(task Task) {
	fmt.Println("Executing",task.id)
	err := executeTask(task)

	if err != nil {
		if task.retryCount < t.maxRetryCount {
			task.retryCount++
			t.failed <- task
		} else {
			t.result <- "Task failed: " + task.id
		}
	} else {
		t.result <- "Task success: " + task.id
	}
}

func executeTask(task Task) error {
	select {
	case <-task.ctx.Done():
		return task.ctx.Err()
	default:
		return task.task()
	}
}
