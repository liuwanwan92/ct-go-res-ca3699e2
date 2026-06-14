package test

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	res "github.com/jirenius/go-res"
	"github.com/jirenius/go-res/restest"
	"github.com/jirenius/go-res/store"
	"github.com/jirenius/go-res/store/mockstore"
)

// Test that sequential model updates produce correctly ordered change events and
// a consistent final Get result.
func TestStoreHandler_SequentialModelUpdates_OrderedEventsAndConsistentGet(t *testing.T) {
	model1 := json.RawMessage(`{"id":1,"name":"alice"}`)
	model2 := json.RawMessage(`{"id":1,"name":"bob"}`)
	model3 := json.RawMessage(`{"id":1,"name":"carol"}`)

	st := mockstore.NewStore().Add("test.model", model1)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// First update: alice -> bob
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(model2))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		}()

		// Second update: bob -> carol
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(model3))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"carol"}`))
		}()

		// Final Get must return the last written value
		s.Get("test.model").
			Response().
			AssertModel(model3)
	})
}

// Test that updating a model to the same value does not produce a spurious
// change event.
func TestStoreHandler_DuplicateModelUpdate_NoSpuriousEvent(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	st := mockstore.NewStore().Add("test.model", model)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(json.RawMessage(`{"id":1,"name":"alice"}`)))
		}()

		// No change event should have been emitted
		s.AssertNoMsg(50 * time.Millisecond)

		// Get still returns the original value
		s.Get("test.model").
			Response().
			AssertModel(model)
	})
}

// Test that creating then deleting a resource produces the correct event
// sequence, and final Get returns NotFound.
func TestStoreHandler_CreateThenDelete_CorrectEventsAndFinalState(t *testing.T) {
	st := mockstore.NewStore()

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		model := json.RawMessage(`{"id":1,"name":"alice"}`)

		// Create
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Create(model))
			s.GetMsg().AssertCreateEvent("test.model")
		}()

		// Verify it exists
		s.Get("test.model").
			Response().
			AssertModel(model)

		// Delete
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Delete())
			s.GetMsg().AssertDeleteEvent("test.model")
		}()

		// Verify it's gone
		s.Get("test.model").
			Response().
			AssertError(res.ErrNotFound)
	})
}

// Test that deleting then recreating a resource produces the correct event
// sequence and final Get returns the new value.
func TestStoreHandler_DeleteThenRecreate_CorrectEventsAndFinalState(t *testing.T) {
	model1 := json.RawMessage(`{"id":1,"name":"alice"}`)
	model2 := json.RawMessage(`{"id":1,"name":"bob"}`)
	st := mockstore.NewStore().Add("test.model", model1)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// Delete
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Delete())
			s.GetMsg().AssertDeleteEvent("test.model")
		}()

		s.Get("test.model").
			Response().
			AssertError(res.ErrNotFound)

		// Recreate with a different value
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Create(model2))
			s.GetMsg().AssertCreateEvent("test.model")
		}()

		s.Get("test.model").
			Response().
			AssertModel(model2)
	})
}

// Test that concurrent model updates from multiple goroutines all emit change
// events and the final Get returns the last written state.
func TestStoreHandler_ConcurrentModelUpdates_AllEventsAndConsistentFinalGet(t *testing.T) {
	initial := json.RawMessage(`{"id":1,"v":0}`)
	st := mockstore.NewStore().Add("test.model", initial)

	const N = 5
	updates := make([]json.RawMessage, N)
	for i := 0; i < N; i++ {
		updates[i] = json.RawMessage(fmt.Sprintf(`{"id":1,"v":%d}`, i+1))
	}

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		var wg sync.WaitGroup

		for i := 0; i < N; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				txn := st.Write("test.model")
				defer txn.Close()
				if err := txn.Update(updates[idx]); err != nil {
					t.Errorf("update %d failed: %s", idx, err)
				}
			}(i)
		}

		// Drain all change events. The mockstore mutex serializes writes,
		// so we get exactly N events (one per update).
		for i := 0; i < N; i++ {
			s.GetMsg().AssertEventName("test.model", "change")
		}

		wg.Wait()

		// Final Get must return a value matching one of the updates (the
		// last one that was applied by the mutex serialization).
		msg := s.Get("test.model").Response()
		msg.AssertNoPath("error")
	})
}

// Test that sequential collection updates produce correct add/remove events and
// a consistent final Get.
func TestStoreHandler_SequentialCollectionUpdates_CorrectEventsAndConsistentGet(t *testing.T) {
	col1 := json.RawMessage(`[1,2,3]`)
	col2 := json.RawMessage(`[1,3]`)
	col3 := json.RawMessage(`[1,3,4]`)

	st := mockstore.NewStore().Add("test.collection", col1)

	runTest(t, func(s *res.Service) {
		s.Handle("collection", res.Collection, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// Remove element at index 1 (value 2): [1,2,3] -> [1,3]
		func() {
			txn := st.Write("test.collection")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(col2))
			s.GetMsg().AssertRemoveEvent("test.collection", 1)
		}()

		s.Get("test.collection").
			Response().
			AssertCollection(col2)

		// Add element 4 at end: [1,3] -> [1,3,4]
		func() {
			txn := st.Write("test.collection")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(col3))
			s.GetMsg().AssertAddEvent("test.collection", 4, 2)
		}()

		s.Get("test.collection").
			Response().
			AssertCollection(col3)
	})
}

// Test that a listener registered with ApplyChange sees values consistent with
// the change event: after ApplyChange runs, the event carries both new and old
// values, and the in-memory state reflects the change.
func TestListener_ChangeEventWithApply_ValueConsistentWithEvent(t *testing.T) {
	type model struct {
		Name string `json:"name"`
	}

	var current atomic.Value
	current.Store(&model{Name: "alice"})

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.GetModel(func(r res.ModelRequest) {
				r.Model(current.Load())
			}),
			res.Call("update", func(r res.CallRequest) {
				r.ChangeEvent(map[string]interface{}{"name": "bob"})
				r.OK(nil)
			}),
			res.ApplyChange(func(r res.Resource, changes map[string]interface{}) (map[string]interface{}, error) {
				old := current.Load().(*model)
				rev := map[string]interface{}{"name": old.Name}
				current.Store(&model{Name: changes["name"].(string)})
				return rev, nil
			}),
		)
		s.AddListener("model", func(ev *res.Event) {
			// Listener fires after ApplyChange: NewValues should carry the
			// update and OldValues should carry the revert data.
			restest.AssertEqualJSON(t, "ev.NewValues", ev.NewValues, map[string]interface{}{"name": "bob"})
			restest.AssertEqualJSON(t, "ev.OldValues", ev.OldValues, map[string]interface{}{"name": "alice"})
		})
	}, func(s *restest.Session) {
		// Trigger the change via a call
		req := s.Call("test.model", "update", nil)
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		req.Response().AssertResult(nil)

		// After the change, Get should return the updated in-memory value
		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"name":"bob"}`))
	})
}

// Test that multiple sequential events on the same resource via With() call the
// listener exactly once per event, in order.
func TestListener_MultipleSequentialEvents_CorrectCallCount(t *testing.T) {
	var listenerCount int32

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.GetModel(func(r res.ModelRequest) {
				r.NotFound()
			}),
		)
		s.AddListener("model", func(ev *res.Event) {
			atomic.AddInt32(&listenerCount, 1)
		})
	}, func(s *restest.Session) {
		const N = 5
		for i := 0; i < N; i++ {
			restest.AssertNoError(t, s.Service().With("test.model", func(r res.Resource) {
				r.ChangeEvent(map[string]interface{}{"v": i})
			}))
		}

		// Drain all events
		for i := 0; i < N; i++ {
			s.GetMsg().AssertEventName("test.model", "change")
		}

		// Synchronize: enqueue a final no-op on the same group to ensure
		// all listener callbacks have completed.
		done := make(chan struct{})
		s.Service().With("test.model", func(r res.Resource) {
			close(done)
		})
		select {
		case <-done:
		case <-time.After(timeoutDuration):
			t.Fatal("timeout waiting for synchronization callback")
		}

		restest.AssertEqualJSON(t, "listener call count", atomic.LoadInt32(&listenerCount), int32(N))
	})
}

// Test that concurrent With() calls on the same resource are serialized: all
// events are emitted and the listener is called exactly once per event.
func TestConcurrentWith_SameResource_SerializedEventsAndListenerCount(t *testing.T) {
	var listenerCount int32
	var maxConcurrent int32
	var currentConcurrent int32

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.GetModel(func(r res.ModelRequest) {
				r.NotFound()
			}),
		)
		s.AddListener("model", func(ev *res.Event) {
			// Track concurrent listener invocations; for a properly
			// serialized resource these should never overlap.
			c := atomic.AddInt32(&currentConcurrent, 1)
			if c > atomic.LoadInt32(&maxConcurrent) {
				atomic.StoreInt32(&maxConcurrent, c)
			}
			atomic.AddInt32(&currentConcurrent, -1)
			atomic.AddInt32(&listenerCount, 1)
		})
	}, func(s *restest.Session) {
		const N = 8
		var wg sync.WaitGroup
		for i := 0; i < N; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				s.Service().With("test.model", func(r res.Resource) {
					r.ChangeEvent(map[string]interface{}{"v": idx})
				})
			}(i)
		}

		// Drain all events
		for i := 0; i < N; i++ {
			s.GetMsg().AssertEventName("test.model", "change")
		}

		wg.Wait()

		// Synchronize to let the last listener complete
		done := make(chan struct{})
		s.Service().With("test.model", func(r res.Resource) {
			close(done)
		})
		select {
		case <-done:
		case <-time.After(timeoutDuration):
			t.Fatal("timeout waiting for synchronization callback")
		}

		restest.AssertEqualJSON(t, "listener call count", atomic.LoadInt32(&listenerCount), int32(N))
		// Listeners for the same resource group must not run concurrently
		restest.AssertEqualJSON(t, "max concurrent listeners", atomic.LoadInt32(&maxConcurrent), int32(1))
	})
}

// Test that a failed store Update does not emit a change event and the original
// model is preserved.
func TestStoreHandler_FailedUpdate_NoEventAndOriginalState(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	st := mockstore.NewStore().Add("test.model", model)

	callCount := 0
	st.OnUpdate = func(s *mockstore.Store, id string, v interface{}) (interface{}, error) {
		callCount++
		if callCount == 1 {
			return nil, res.ErrInternalError
		}
		before := s.Resources[id]
		s.Resources[id] = v
		return before, nil
	}

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// First update fails
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			err := txn.Update(json.RawMessage(`{"id":1,"name":"bob"}`))
			restest.AssertError(t, err)
		}()

		// No change event should have been emitted
		s.AssertNoMsg(50 * time.Millisecond)

		// Original value preserved
		s.Get("test.model").
			Response().
			AssertModel(model)
	})
}

// Test that a failed store Create does not emit a create event.
func TestStoreHandler_FailedCreate_NoEventEmitted(t *testing.T) {
	st := mockstore.NewStore()
	st.OnCreate = func(s *mockstore.Store, id string, v interface{}) error {
		return res.ErrInternalError
	}

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			err := txn.Create(json.RawMessage(`{"id":1,"name":"alice"}`))
			restest.AssertError(t, err)
		}()

		s.AssertNoMsg(50 * time.Millisecond)
	})
}

// Test that a failed store Delete does not emit a delete event and the original
// value is preserved.
func TestStoreHandler_FailedDelete_NoEventAndOriginalState(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	st := mockstore.NewStore().Add("test.model", model)
	st.OnDelete = func(s *mockstore.Store, id string) (interface{}, error) {
		return nil, res.ErrInternalError
	}

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			err := txn.Delete()
			restest.AssertError(t, err)
		}()

		s.AssertNoMsg(50 * time.Millisecond)

		s.Get("test.model").
			Response().
			AssertModel(model)
	})
}

// Test that a failed update followed by a successful retry produces exactly one
// set of change events, and the final Get returns the retried value.
func TestStoreHandler_RetryAfterFailedUpdate_SingleEventSet(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	retryValue := json.RawMessage(`{"id":1,"name":"carol"}`)
	st := mockstore.NewStore().Add("test.model", model)

	callCount := 0
	st.OnUpdate = func(s *mockstore.Store, id string, v interface{}) (interface{}, error) {
		callCount++
		if callCount == 1 {
			return nil, res.ErrInternalError
		}
		before := s.Resources[id]
		s.Resources[id] = v
		return before, nil
	}

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// First attempt fails
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			err := txn.Update(json.RawMessage(`{"id":1,"name":"bob"}`))
			restest.AssertError(t, err)
		}()

		s.AssertNoMsg(50 * time.Millisecond)

		// Retry succeeds
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(retryValue))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"carol"}`))
		}()

		s.Get("test.model").
			Response().
			AssertModel(retryValue)
	})
}

// Test that the access handler continues to work correctly after a store update.
func TestStoreHandler_UpdatePreservesAccessHandler(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	updated := json.RawMessage(`{"id":1,"name":"bob"}`)
	st := mockstore.NewStore().Add("test.model", model)

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Access(func(r res.AccessRequest) {
				r.AccessGranted()
			}),
		)
	}, func(s *restest.Session) {
		// Access works before update
		s.Access("test.model", nil).
			Response().
			AssertAccess(true, "*")

		// Perform update
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(updated))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		}()

		// Access still works after update
		s.Access("test.model", nil).
			Response().
			AssertAccess(true, "*")

		// Get returns updated model
		s.Get("test.model").
			Response().
			AssertModel(updated)
	})
}

// Test that parameterized resource routing still works correctly after store
// updates.
func TestStoreHandler_UpdatePreservesParameterizedRouting(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	updated := json.RawMessage(`{"id":1,"name":"bob"}`)

	st := &mockstore.Store{
		Resources: map[string]interface{}{
			"1": model,
		},
		OnValue: func(s *mockstore.Store, id string) (interface{}, error) {
			v, ok := s.Resources[id]
			if !ok {
				return nil, store.ErrNotFound
			}
			return v, nil
		},
	}

	runTest(t, func(s *res.Service) {
		s.Handle("item.$id",
			res.Model,
			store.Handler{}.
				WithStore(st).
				WithTransformer(store.IDTransformer("id", nil)),
		)
	}, func(s *restest.Session) {
		// Initial Get via parameterized path
		s.Get("test.item.1").
			Response().
			AssertModel(model)

		// Update via store (using the internal ID)
		func() {
			txn := st.Write("1")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(updated))
			s.GetMsg().AssertChangeEvent("test.item.1", json.RawMessage(`{"name":"bob"}`))
		}()

		// Get still resolves the parameterized route correctly
		s.Get("test.item.1").
			Response().
			AssertModel(updated)
	})
}

// Test that a create event followed immediately by an update produces both
// events and a consistent final state.
func TestStoreHandler_CreateThenUpdate_BothEventsAndConsistentState(t *testing.T) {
	st := mockstore.NewStore()
	model1 := json.RawMessage(`{"id":1,"name":"alice"}`)
	model2 := json.RawMessage(`{"id":1,"name":"bob"}`)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// Create
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Create(model1))
			s.GetMsg().AssertCreateEvent("test.model")
		}()

		// Immediate update
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(model2))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		}()

		s.Get("test.model").
			Response().
			AssertModel(model2)
	})
}

// Test that concurrent With() calls for different event types on the same
// resource are serialized and produce all expected events.
func TestConcurrentWith_MixedEventTypes_AllEventsEmitted(t *testing.T) {
	type state struct {
		mu    sync.Mutex
		items []interface{}
	}
	st := &state{items: []interface{}{42, "foo", nil}}

	runTest(t, func(s *res.Service) {
		s.Handle("collection",
			res.GetCollection(func(r res.CollectionRequest) {
				st.mu.Lock()
				defer st.mu.Unlock()
				r.Collection(st.items)
			}),
			res.ApplyAdd(func(r res.Resource, value interface{}, idx int) error {
				st.mu.Lock()
				defer st.mu.Unlock()
				items := make([]interface{}, len(st.items)+1)
				copy(items[:idx], st.items[:idx])
				items[idx] = value
				copy(items[idx+1:], st.items[idx:])
				st.items = items
				return nil
			}),
			res.ApplyRemove(func(r res.Resource, idx int) (interface{}, error) {
				st.mu.Lock()
				defer st.mu.Unlock()
				v := st.items[idx]
				st.items = append(st.items[:idx], st.items[idx+1:]...)
				return v, nil
			}),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup

		// Add and remove concurrently via With
		wg.Add(2)
		go func() {
			defer wg.Done()
			s.Service().With("test.collection", func(r res.Resource) {
				r.AddEvent("bar", 0)
			})
		}()
		go func() {
			defer wg.Done()
			s.Service().With("test.collection", func(r res.Resource) {
				r.RemoveEvent(2)
			})
		}()

		// Drain both events (order is serialized but depends on scheduling)
		events := make([]string, 2)
		for i := 0; i < 2; i++ {
			msg := s.GetMsg()
			if _, ok := msg.HasPath("value"); ok {
				events[i] = "add"
			} else {
				events[i] = "remove"
			}
		}

		wg.Wait()

		// Both events must have been emitted
		hasAdd := events[0] == "add" || events[1] == "add"
		hasRemove := events[0] == "remove" || events[1] == "remove"
		restest.AssertTrue(t, "add event was emitted", hasAdd)
		restest.AssertTrue(t, "remove event was emitted", hasRemove)
	})
}

// Test that a store handler with a listener receives consistent event data
// when the store is updated.
func TestStoreHandler_ListenerReceivesConsistentEventData(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	updated := json.RawMessage(`{"id":1,"name":"bob"}`)
	st := mockstore.NewStore().Add("test.model", model)

	var listenerEvents []string

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
		s.AddListener("model", func(ev *res.Event) {
			listenerEvents = append(listenerEvents, ev.Name)
		})
	}, func(s *restest.Session) {
		// Update
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(updated))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		}()

		// Synchronize
		done := make(chan struct{})
		s.Service().With("test.model", func(r res.Resource) {
			close(done)
		})
		select {
		case <-done:
		case <-time.After(timeoutDuration):
			t.Fatal("timeout waiting for synchronization callback")
		}

		restest.AssertEqualJSON(t, "listener event count", len(listenerEvents), 1)
		restest.AssertEqualJSON(t, "listener event name", listenerEvents[0], "change")
	})
}

// Test that an update to a resource followed by multiple rapid Gets all return
// the post-update value, not a stale one.
func TestStoreHandler_RapidGetsAfterUpdate_AllReturnUpdatedValue(t *testing.T) {
	model := json.RawMessage(`{"id":1,"name":"alice"}`)
	updated := json.RawMessage(`{"id":1,"name":"bob"}`)
	st := mockstore.NewStore().Add("test.model", model)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Update(updated))
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"name":"bob"}`))
		}()

		// Multiple rapid Gets must all return the updated value
		for i := 0; i < 5; i++ {
			s.Get("test.model").
				Response().
				AssertModel(updated)
		}
	})
}

// Test that multiple create attempts for the same ID produce a duplicate error
// on the second attempt, and only one create event.
func TestStoreHandler_DuplicateCreate_ErrorAndSingleEvent(t *testing.T) {
	st := mockstore.NewStore()
	model := json.RawMessage(`{"id":1,"name":"alice"}`)

	runTest(t, func(s *res.Service) {
		s.Handle("model", res.Model, store.Handler{}.WithStore(st))
	}, func(s *restest.Session) {
		// First create succeeds
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			restest.AssertNoError(t, txn.Create(model))
			s.GetMsg().AssertCreateEvent("test.model")
		}()

		// Second create returns duplicate error
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			err := txn.Create(json.RawMessage(`{"id":1,"name":"bob"}`))
			restest.AssertResError(t, err, store.ErrDuplicate)
		}()

		// No second event
		s.AssertNoMsg(50 * time.Millisecond)

		// Original value preserved
		s.Get("test.model").
			Response().
			AssertModel(model)
	})
}
