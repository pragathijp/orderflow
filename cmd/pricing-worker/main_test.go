package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSuperviseComponentsStopsBothOnRootCancellation(t *testing.T) {
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 2)
	component := func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() { done <- superviseComponents(rootCtx, component, component) }()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("both service components did not start")
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful root cancellation returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("component supervisor did not join both components")
	}
}

func TestSuperviseComponentsPreservesComponentErrorsDuringRootCancellation(t *testing.T) {
	for _, test := range []struct {
		name      string
		component string
		wantErr   error
	}{
		{name: "Kafka error", component: "Kafka intake", wantErr: errors.New("fetch failed")},
		{name: "worker error", component: "inbox recovery", wantErr: errors.New("scanner failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			rootCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := make(chan struct{}, 2)
			componentRun := func(name string) componentRunner {
				return func(ctx context.Context) error {
					started <- struct{}{}
					<-ctx.Done()
					if name == test.component {
						return test.wantErr
					}
					return ctx.Err()
				}
			}
			done := make(chan error, 1)
			go func() {
				done <- superviseComponents(rootCtx, componentRun("Kafka intake"), componentRun("inbox recovery"))
			}()
			for range 2 {
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("both components did not start")
				}
			}
			cancel()
			if err := <-done; !errors.Is(err, test.wantErr) {
				t.Fatalf("supervisor error=%v, want component error %v", err, test.wantErr)
			}
		})
	}
}

func TestSuperviseComponentsPreservesBothGenuineErrors(t *testing.T) {
	kafkaErr := errors.New("Kafka fetch failed")
	workerErr := errors.New("inbox scan failed")
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kafkaRun := func(context.Context) error { return kafkaErr }
	workerRun := func(ctx context.Context) error {
		<-ctx.Done()
		return workerErr
	}
	err := superviseComponents(rootCtx, kafkaRun, workerRun)
	if !errors.Is(err, kafkaErr) || !errors.Is(err, workerErr) {
		t.Fatalf("supervisor error=%v, want both %v and %v", err, kafkaErr, workerErr)
	}
}

func TestSuperviseComponentsReportsUnexpectedNilReturns(t *testing.T) {
	for _, component := range []string{"Kafka intake", "inbox recovery"} {
		t.Run(component, func(t *testing.T) {
			rootCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			siblingStopped := make(chan struct{})
			waitForCancellation := func(ctx context.Context) error {
				<-ctx.Done()
				close(siblingStopped)
				return ctx.Err()
			}
			returnNil := func(context.Context) error { return nil }
			kafkaRun, workerRun := returnNil, waitForCancellation
			if component == "inbox recovery" {
				kafkaRun, workerRun = waitForCancellation, returnNil
			}
			err := superviseComponents(rootCtx, kafkaRun, workerRun)
			if err == nil || !strings.Contains(err.Error(), component+" stopped unexpectedly") {
				t.Fatalf("supervisor error=%v, want unexpected %s return", err, component)
			}
			select {
			case <-siblingStopped:
			default:
				t.Fatal("supervisor returned before the sibling stopped")
			}
		})
	}
}

func TestSuperviseComponentsJoinsBothGoroutinesBeforeReturn(t *testing.T) {
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	releaseWorker := make(chan struct{})
	workerCancelled := make(chan struct{})
	workerExited := make(chan struct{})
	supervisorDone := make(chan error, 1)
	go func() {
		supervisorDone <- superviseComponents(rootCtx,
			func(context.Context) error { return errors.New("Kafka failed") },
			func(ctx context.Context) error {
				<-ctx.Done()
				close(workerCancelled)
				<-releaseWorker
				close(workerExited)
				return ctx.Err()
			},
		)
	}()
	select {
	case <-workerCancelled:
	case <-time.After(time.Second):
		t.Fatal("sibling did not receive cancellation")
	}
	select {
	case err := <-supervisorDone:
		t.Fatalf("supervisor returned before worker was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseWorker)
	err := <-supervisorDone
	if err == nil || !strings.Contains(err.Error(), "Kafka intake stopped") {
		t.Fatalf("supervisor error=%v, want Kafka failure", err)
	}
	select {
	case <-workerExited:
	default:
		t.Fatal("supervisor returned before worker goroutine exited")
	}
}

func TestCloseResourcesClosesKafkaBeforePostgreSQL(t *testing.T) {
	var mu sync.Mutex
	var closed []string
	resource := func(name string) closeResource {
		return closeFunc(func() {
			mu.Lock()
			defer mu.Unlock()
			closed = append(closed, name)
		})
	}
	closeResources(resource("kafka"), resource("postgres"))
	if len(closed) != 2 || closed[0] != "kafka" || closed[1] != "postgres" {
		t.Fatalf("resource close order=%v, want [kafka postgres]", closed)
	}
}

type closeFunc func()

func (f closeFunc) Close() { f() }
