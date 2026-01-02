/*
Copyright 2019 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package operationexecutor

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/goleak"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/kubernetes/pkg/kubelet/pluginmanager/cache"
	"k8s.io/kubernetes/test/utils/ktesting"
)

const (
	numPluginsToRegister   = 2
	numPluginsToUnregister = 2
)

var _ OperationGenerator = &fakeOperationGenerator{}
var socketDir string

func init() {
	d, err := os.MkdirTemp("", "operation_executor_test")
	if err != nil {
		panic(fmt.Sprintf("Could not create a temp directory: %s", d))
	}
	socketDir = d
}

func TestOperationExecutor_RegisterPlugin_ConcurrentRegisterPlugin(t *testing.T) {
	tCtx, ch, quit, oe := setup(t)
	for i := 0; i < numPluginsToRegister; i++ {
		socketPath := fmt.Sprintf("%s/plugin-%d.sock", socketDir, i)
		err := oe.RegisterPlugin(tCtx, socketPath, uuid.NewUUID(), nil /* plugin handlers */, nil /* actual state of the world updator */)
		assert.NoError(t, err)
	}
	if !isOperationRunConcurrently(ch, quit, numPluginsToRegister) {
		t.Fatalf("Unable to start register operations in Concurrent for plugins")
	}
}

func TestOperationExecutor_RegisterPlugin_SerialRegisterPlugin(t *testing.T) {
	tCtx, ch, quit, oe := setup(t)
	socketPath := fmt.Sprintf("%s/plugin-serial.sock", socketDir)

	// First registration should not fail.
	err := oe.RegisterPlugin(tCtx, socketPath, uuid.NewUUID(), nil /* plugin handlers */, nil /* actual state of the world updator */)
	assert.NoError(t, err)

	for i := 1; i < numPluginsToRegister; i++ {
		err := oe.RegisterPlugin(tCtx, socketPath, uuid.NewUUID(), nil /* plugin handlers */, nil /* actual state of the world updator */)
		if err == nil {
			t.Fatalf("RegisterPlugin did not fail. Expected: <Failed to create operation with name \"%s\". An operation with that name is already executing.> Actual: <no error>", socketPath)
		}

	}
	if !isOperationRunSerially(ch, quit) {
		t.Fatalf("Unable to start register operations serially for plugins")
	}
}

func TestOperationExecutor_UnregisterPlugin_ConcurrentUnregisterPlugin(t *testing.T) {
	tCtx, ch, quit, oe := setup(t)
	for i := 0; i < numPluginsToUnregister; i++ {
		socketPath := "socket-path" + strconv.Itoa(i)
		pluginInfo := cache.PluginInfo{SocketPath: socketPath}
		_ = oe.UnregisterPlugin(tCtx, pluginInfo, nil /* actual state of the world updator */)
	}
	if !isOperationRunConcurrently(ch, quit, numPluginsToUnregister) {
		t.Fatalf("Unable to start unregister operations in Concurrent for plugins")
	}
}

func TestOperationExecutor_UnregisterPlugin_SerialUnregisterPlugin(t *testing.T) {
	tCtx, ch, quit, oe := setup(t)
	socketPath := fmt.Sprintf("%s/plugin-serial.sock", socketDir)
	for i := 0; i < numPluginsToUnregister; i++ {
		pluginInfo := cache.PluginInfo{SocketPath: socketPath}
		_ = oe.UnregisterPlugin(tCtx, pluginInfo, nil /* actual state of the world updator */)
	}
	if !isOperationRunSerially(ch, quit) {
		t.Fatalf("Unable to start unregister operations serially for plugins")
	}
}

type fakeOperationGenerator struct {
	ch   chan interface{}
	quit chan interface{}
}

func newFakeOperationGenerator(ch chan interface{}, quit chan interface{}) OperationGenerator {
	return &fakeOperationGenerator{
		ch:   ch,
		quit: quit,
	}
}

func (fopg *fakeOperationGenerator) GenerateRegisterPluginFunc(
	ctx context.Context,
	socketPath string,
	pluginUUID types.UID,
	pluginHandlers map[string]cache.PluginHandler,
	actualStateOfWorldUpdater ActualStateOfWorldUpdater) func() error {

	opFunc := func() error {
		startOperationAndBlock(fopg.ch, fopg.quit)
		return nil
	}
	return opFunc
}

func (fopg *fakeOperationGenerator) GenerateUnregisterPluginFunc(
	ctx context.Context,
	pluginInfo cache.PluginInfo,
	actualStateOfWorldUpdater ActualStateOfWorldUpdater) func() error {
	opFunc := func() error {
		startOperationAndBlock(fopg.ch, fopg.quit)
		return nil
	}
	return opFunc
}

func isOperationRunSerially(ch <-chan interface{}, quit chan<- interface{}) bool {
	defer close(quit)
	numOperationsStarted := 0
loop:
	for {
		select {
		case <-ch:
			numOperationsStarted++
			if numOperationsStarted > 1 {
				return false
			}
		case <-time.After(5 * time.Second):
			break loop
		}
	}
	return true
}

func isOperationRunConcurrently(ch <-chan interface{}, quit chan<- interface{}, numOperationsToRun int) bool {
	defer close(quit)
	numOperationsStarted := 0
loop:
	for {
		select {
		case <-ch:
			numOperationsStarted++
			if numOperationsStarted == numOperationsToRun {
				return true
			}
		case <-time.After(5 * time.Second):
			break loop
		}
	}
	return false
}

func setup(t *testing.T) (context.Context, chan interface{}, chan interface{}, OperationExecutor) {
	tCtx := ktesting.Init(t)
	// Use a buffered channel to prevent goroutine leaks when time.After
	// triggers before all operations send on ch. Buffer size matches max
	// concurrent operations (numPluginsToRegister/numPluginsToUnregister).
	ch, quit := make(chan interface{}, 2), make(chan interface{})
	return tCtx, ch, quit, NewOperationExecutor(newFakeOperationGenerator(ch, quit))
}

// This function starts by writing to ch and blocks on the quit channel
// until it is closed by the currently running test
func startOperationAndBlock(ch chan<- interface{}, quit <-chan interface{}) {
	ch <- nil
	<-quit
}

// TestGoroutineLeak verifies that the buffered channel fix prevents the
// goroutine leak issue described in #134939. When time.After triggers before
// all operations send on ch, goroutines should not block forever because the
// buffered channel allows sends to complete.
func TestGoroutineLeak(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreTopFunction("os/signal.NotifyContext.func1"),
		goleak.IgnoreTopFunction("k8s.io/kubernetes/test/utils/ktesting.init.1.func1"),
		goleak.IgnoreTopFunction("k8s.io/kubernetes/test/utils/ktesting.(*progressReporter).run"),
		goleak.IgnoreTopFunction("k8s.io/kubernetes/test/utils/ktesting.withTimeout.func2"))

	tCtx := ktesting.Init(t)
	// Use a buffered channel to prevent goroutine leaks. Buffer size of 2
	// matches the number of concurrent operations (2 goroutines).
	ch, quit := make(chan interface{}, 2), make(chan interface{})
	oe := NewOperationExecutor(newLeakyOperationGenerator(ch, quit))

	for i := 0; i < 2; i++ {
		socketPath := "socket-path" + strconv.Itoa(i)
		pluginInfo := cache.PluginInfo{SocketPath: socketPath}
		_ = oe.UnregisterPlugin(tCtx, pluginInfo, nil)
	}

	// Use a short timeout to trigger the race condition
	if !isOperationRunConcurrentlyWithTimeout(ch, quit, 2, 100*time.Millisecond) {
		t.Logf("Timeout triggered before all operations completed (expected for this test)")
	}
}

// leakyOperationGenerator adds a delay before sending on ch to force the race condition
type leakyOperationGenerator struct {
	ch   chan interface{}
	quit chan interface{}
}

func newLeakyOperationGenerator(ch chan interface{}, quit chan interface{}) OperationGenerator {
	return &leakyOperationGenerator{
		ch:   ch,
		quit: quit,
	}
}

func (g *leakyOperationGenerator) GenerateRegisterPluginFunc(
	ctx context.Context,
	socketPath string,
	pluginUUID types.UID,
	pluginHandlers map[string]cache.PluginHandler,
	actualStateOfWorldUpdater ActualStateOfWorldUpdater) func() error {
	return func() error {
		startOperationAndBlockWithDelay(g.ch, g.quit)
		return nil
	}
}

func (g *leakyOperationGenerator) GenerateUnregisterPluginFunc(
	ctx context.Context,
	pluginInfo cache.PluginInfo,
	actualStateOfWorldUpdater ActualStateOfWorldUpdater) func() error {
	return func() error {
		startOperationAndBlockWithDelay(g.ch, g.quit)
		return nil
	}
}

func startOperationAndBlockWithDelay(ch chan<- interface{}, quit <-chan interface{}) {
	time.Sleep(200 * time.Millisecond) // Delay to ensure timeout happens first
	ch <- nil                          // This will block forever if receiver has left
	<-quit
}

func isOperationRunConcurrentlyWithTimeout(ch <-chan interface{}, quit chan<- interface{}, numOperationsToRun int, timeout time.Duration) bool {
	defer close(quit)
	numOperationsStarted := 0
loop:
	for {
		select {
		case <-ch:
			numOperationsStarted++
			if numOperationsStarted == numOperationsToRun {
				return true
			}
		case <-time.After(timeout):
			break loop
		}
	}
	return false
}
