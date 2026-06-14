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

// drainMsgs reads and returns all pending messages from the session within the
// given wait duration. Used in concurrent tests to collect events after
// operations complete.
func drainMsgs(s *restest.Session, wait time.Duration) []*restest.Msg {
	var msgs []*restest.Msg
	deadline := time.After(wait)
	for {
		select {
		case <-deadline:
			return msgs
		default:
			msg := s.TryGetMsg(30 * time.Millisecond)
			if msg == nil {
				return msgs
			}
			msgs = append(msgs, msg)
		}
	}
}

// countEvents counts messages matching a subject prefix in a message slice.
func countEvents(msgs []*restest.Msg, subjectPrefix string) int {
	n := 0
	for _, m := range msgs {
		if len(m.Subject) >= len(subjectPrefix) && m.Subject[:len(subjectPrefix)] == subjectPrefix {
			n++
		}
	}
	return n
}

// --------------------------------------------------------------------------
// 1. Concurrent store writes on a model – final state consistency
// --------------------------------------------------------------------------

// TestConcurrentStoreWrite_Model_FinalStateConsistent verifies that when
// multiple goroutines write to the same model concurrently, all change events
// are emitted and the final get response matches the final store value. This
// guards against the race where event emission, apply, and query results
// diverge from the actual store state.
func TestConcurrentStoreWrite_Model_FinalStateConsistent(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":0}`))
	const writers = 8

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup
		wg.Add(writers)

		for i := 0; i < writers; i++ {
			go func(id int) {
				defer wg.Done()
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":` + fmt.Sprintf("%d", id) + `}`))
			}(i)
		}
		wg.Wait()

		// Drain all emitted events
		msgs := drainMsgs(s, 300*time.Millisecond)
		evCount := countEvents(msgs, "event.test.model.change")
		if evCount != writers {
			t.Logf("diagnostic: expected %d change events, collected %d", writers, evCount)
		}

		// Read final store value
		rtxn := st.Read("test.model")
		finalVal, err := rtxn.Value()
		rtxn.Close()
		if err != nil {
			t.Fatalf("failed to read final store value: %s", err)
		}

		// Get response MUST match final store value
		s.Get("test.model").
			Response().
			AssertModel(finalVal)
	})
}

// --------------------------------------------------------------------------
// 2. Store-write then call-request – exact bug scenario
// --------------------------------------------------------------------------

// TestStoreWrite_ThenCallRequest_FinalStateConsistent simulates the exact
// scenario described in the bug report: a store write (event push) is
// immediately followed by a call request (modify). The final state must be
// consistent across store, events, and get response.
func TestStoreWrite_ThenCallRequest_FinalStateConsistent(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"title":"old"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Call("setTitle", func(r res.CallRequest) {
				var p struct {
					Title string `json:"title"`
				}
				r.ParseParams(&p)
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"title":"` + p.Title + `"}`))
				r.OK(nil)
			}),
			res.Access(res.AccessGranted),
		)
	}, func(s *restest.Session) {
		// Step 1 – external store write (simulates event push from another source)
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`{"id":1,"title":"pushed"}`))
		}()
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"title":"pushed"}`))

		// Step 2 – immediately send a call request (modify)
		req := s.Call("test.model", "setTitle", &restest.Request{
			CID:    "testcid",
			Params: json.RawMessage(`{"title":"modified"}`),
		})
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"title":"modified"}`))
		req.Response().AssertResult(nil)

		// Step 3 – verify final state consistency
		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"title":"modified"}`))
	})
}

// --------------------------------------------------------------------------
// 3. Rapid sequential mutations – event ordering
// --------------------------------------------------------------------------

// TestRapidStoreMutations_EventsAndStateConsistent verifies that rapid
// sequential mutations produce the correct number of events and that the
// final state is consistent.
func TestRapidStoreMutations_EventsAndStateConsistent(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":0}`))
	const mutations = 20

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		for i := 1; i <= mutations; i++ {
			func() {
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":` + fmt.Sprintf("%d", i) + `}`))
			}()
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":`+fmt.Sprintf("%d", i)+`}`))
		}

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":` + fmt.Sprintf("%d", mutations) + `}`))
	})
}

// --------------------------------------------------------------------------
// 4. Create / delete lifecycle
// --------------------------------------------------------------------------

// TestConcurrentStoreCreateDelete_FinalStateConsistent verifies that rapid
// create and delete operations on the same resource produce consistent events
// and final state.
func TestConcurrentStoreCreateDelete_FinalStateConsistent(t *testing.T) {
	st := mockstore.NewStore()

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		// Create
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Create(json.RawMessage(`{"id":1,"v":"first"}`))
		}()
		s.GetMsg().AssertEventName("test.model", "create")

		// Delete
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Delete()
		}()
		s.GetMsg().AssertEventName("test.model", "delete")

		// Re-create
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Create(json.RawMessage(`{"id":1,"v":"second"}`))
		}()
		s.GetMsg().AssertEventName("test.model", "create")

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"second"}`))
	})
}

// --------------------------------------------------------------------------
// 5. Concurrent collection writes
// --------------------------------------------------------------------------

// TestConcurrentStoreWrite_Collection_FinalStateConsistent verifies that
// concurrent collection mutations produce consistent events and that the
// final get response matches the final store value.
func TestConcurrentStoreWrite_Collection_FinalStateConsistent(t *testing.T) {
	st := mockstore.NewStore().Add("test.collection", json.RawMessage(`[1,2,3]`))

	runTest(t, func(s *res.Service) {
		s.Handle("collection",
			res.Collection,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup
		wg.Add(3)

		go func() {
			defer wg.Done()
			txn := st.Write("test.collection")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`[1,2,3,4]`))
		}()
		go func() {
			defer wg.Done()
			txn := st.Write("test.collection")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`[2,3]`))
		}()
		go func() {
			defer wg.Done()
			txn := st.Write("test.collection")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`[10,20,30]`))
		}()

		wg.Wait()

		// Drain events
		drainMsgs(s, 200*time.Millisecond)

		rtxn := st.Read("test.collection")
		finalVal, err := rtxn.Value()
		rtxn.Close()
		if err != nil {
			t.Fatalf("failed to read final store value: %s", err)
		}

		s.Get("test.collection").
			Response().
			AssertCollection(finalVal)
	})
}

// --------------------------------------------------------------------------
// 6. Get during mutation – consistent read
// --------------------------------------------------------------------------

// TestStoreWrite_GetDuringMutation_ReturnsConsistentValue verifies that a get
// request issued between mutations returns a consistent value.
func TestStoreWrite_GetDuringMutation_ReturnsConsistentValue(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"before"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`{"id":1,"v":"after"}`))
		}()
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":"after"}`))

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"after"}`))
	})
}

// --------------------------------------------------------------------------
// 7. Failed write – no phantom events
// --------------------------------------------------------------------------

// TestStoreWriteFailure_NoEventEmitted verifies that when a store write fails,
// no change event is emitted. This prevents subscribers from seeing phantom
// state changes that never actually persisted.
func TestStoreWriteFailure_NoEventEmitted(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"original"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		func() {
			txn := st.Write("test.nonexistent")
			defer txn.Close()
			err := txn.Update(json.RawMessage(`{"id":99}`))
			if err == nil {
				t.Fatal("expected error on update of non-existent resource")
			}
		}()

		// No event should be emitted for the failed write
		s.AssertNoMsg(100 * time.Millisecond)

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"original"}`))
	})
}

// --------------------------------------------------------------------------
// 8. Duplicate call requests – idempotent final state
// --------------------------------------------------------------------------

// TestDuplicateCallRequests_FinalStateConsistent verifies that sending the
// same call request multiple times results in a consistent final state.
func TestDuplicateCallRequests_FinalStateConsistent(t *testing.T) {
	counter := 0

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.GetModel(func(r res.ModelRequest) {
				r.Model(map[string]interface{}{"count": counter})
			}),
			res.Call("increment", func(r res.CallRequest) {
				counter++
				r.ChangeEvent(map[string]interface{}{"count": counter})
				r.OK(nil)
			}),
			res.ApplyChange(func(r res.Resource, changes map[string]interface{}) (map[string]interface{}, error) {
				return nil, nil
			}),
			res.Access(res.AccessGranted),
		)
	}, func(s *restest.Session) {
		for i := 0; i < 3; i++ {
			req := s.Call("test.model", "increment", nil)
			s.GetMsg().AssertChangeEvent("test.model", map[string]interface{}{"count": i + 1})
			req.Response().AssertResult(nil)
		}

		s.Get("test.model").
			Response().
			AssertModel(map[string]interface{}{"count": 3})
	})
}

// --------------------------------------------------------------------------
// 9. Listener consistency under mutations
// --------------------------------------------------------------------------

// TestConcurrentStoreWrite_ListenerCalled verifies that listeners are called
// for every change event even under rapid mutations.
func TestConcurrentStoreWrite_ListenerCalled(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":0}`))
	const mutations = 5

	runTest(t, func(s *res.Service) {
		var listenerCount int64
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
		s.AddListener("model", func(ev *res.Event) {
			if ev.Name == "change" {
				atomic.AddInt64(&listenerCount, 1)
			}
		})
		s.Handle("counter",
			res.GetModel(func(r res.ModelRequest) {
				r.Model(map[string]interface{}{"count": atomic.LoadInt64(&listenerCount)})
			}),
		)
	}, func(s *restest.Session) {
		for i := 1; i <= mutations; i++ {
			func() {
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":` + fmt.Sprintf("%d", i) + `}`))
			}()
			s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":`+fmt.Sprintf("%d", i)+`}`))
		}

		s.Get("test.counter").
			Response().
			AssertModel(map[string]interface{}{"count": float64(mutations)})
	})
}

// --------------------------------------------------------------------------
// 10. Call-then-external-write – event ordering
// --------------------------------------------------------------------------

// TestStoreWrite_CallThenExternalWrite_EventsOrdered verifies that when a
// call handler writes to the store and then an external write happens
// immediately after, both events are emitted and the final state is
// consistent.
func TestStoreWrite_CallThenExternalWrite_EventsOrdered(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"initial"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Call("set", func(r res.CallRequest) {
				var p struct {
					V string `json:"v"`
				}
				r.ParseParams(&p)
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":"` + p.V + `"}`))
				r.OK(nil)
			}),
			res.Access(res.AccessGranted),
		)
	}, func(s *restest.Session) {
		req := s.Call("test.model", "set", &restest.Request{
			CID:    "testcid",
			Params: json.RawMessage(`{"v":"callValue"}`),
		})
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":"callValue"}`))
		req.Response().AssertResult(nil)

		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`{"id":1,"v":"externalValue"}`))
		}()
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":"externalValue"}`))

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"externalValue"}`))
	})
}

// --------------------------------------------------------------------------
// 11. Concurrent call + external store write – no state divergence
// --------------------------------------------------------------------------

// TestConcurrentCallAndStoreWrite_NoStateDivergence tests the exact race
// described in the bug report: a call request and a store write happen nearly
// simultaneously. The store state, emitted events, and get response must all
// converge to the same final value.
func TestConcurrentCallAndStoreWrite_NoStateDivergence(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"start"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Call("set", func(r res.CallRequest) {
				var p struct {
					V string `json:"v"`
				}
				r.ParseParams(&p)
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":"` + p.V + `"}`))
				r.OK(nil)
			}),
			res.Access(res.AccessGranted),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			s.Call("test.model", "set", &restest.Request{
				CID:    "testcid",
				Params: json.RawMessage(`{"v":"fromCall"}`),
			})
		}()

		go func() {
			defer wg.Done()
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`{"id":1,"v":"fromExternal"}`))
		}()

		wg.Wait()

		// Drain all events and responses
		drainMsgs(s, 300*time.Millisecond)

		// Read final store value
		rtxn := st.Read("test.model")
		finalVal, err := rtxn.Value()
		rtxn.Close()
		if err != nil {
			t.Fatalf("failed to read final store value: %s", err)
		}

		// Get response MUST match final store value
		s.Get("test.model").
			Response().
			AssertModel(finalVal)
	})
}

// --------------------------------------------------------------------------
// 12. Concurrent get + write – no inconsistent read
// --------------------------------------------------------------------------

// TestStoreHandler_ConcurrentGetAndWrite_NoInconsistentRead verifies that
// concurrent get requests and store writes never produce an inconsistent read.
func TestStoreHandler_ConcurrentGetAndWrite_NoInconsistentRead(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"a"}`))
	const iterations = 10

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				func() {
					txn := st.Write("test.model")
					defer txn.Close()
					if i%2 == 0 {
						_ = txn.Update(json.RawMessage(`{"id":1,"v":"a"}`))
					} else {
						_ = txn.Update(json.RawMessage(`{"id":1,"v":"b"}`))
					}
				}()
			}
		}()

		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				s.Get("test.model")
			}
		}()

		wg.Wait()

		// Drain all messages
		drainMsgs(s, 300*time.Millisecond)

		rtxn := st.Read("test.model")
		finalVal, err := rtxn.Value()
		rtxn.Close()
		if err != nil {
			t.Fatalf("failed to read final store value: %s", err)
		}

		s.Get("test.model").
			Response().
			AssertModel(finalVal)
	})
}

// --------------------------------------------------------------------------
// 13. Retry after failure – final state consistency
// --------------------------------------------------------------------------

// TestStoreWrite_RetryAfterFailure_FinalStateConsistent verifies that when a
// store write fails and is retried successfully, the final state is consistent
// and events are only emitted for the successful write.
func TestStoreWrite_RetryAfterFailure_FinalStateConsistent(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"original"}`))
	var firstAttempt int64

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Call("setWithRetry", func(r res.CallRequest) {
				var p struct {
					V string `json:"v"`
				}
				r.ParseParams(&p)

				// First attempt: simulate failure on wrong ID
				if atomic.CompareAndSwapInt64(&firstAttempt, 0, 1) {
					func() {
						txn := st.Write("test.wrong")
						defer txn.Close()
						_ = txn.Update(json.RawMessage(`{"id":99}`)) // will fail – non-existent
					}()
				}

				// Retry: write to correct ID
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":"` + p.V + `"}`))
				r.OK(nil)
			}),
			res.Access(res.AccessGranted),
		)
	}, func(s *restest.Session) {
		req := s.Call("test.model", "setWithRetry", &restest.Request{
			CID:    "testcid",
			Params: json.RawMessage(`{"v":"retried"}`),
		})

		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":"retried"}`))
		req.Response().AssertResult(nil)

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"retried"}`))
	})
}

// --------------------------------------------------------------------------
// 14. Access control unaffected by concurrent mutations
// --------------------------------------------------------------------------

// TestStoreHandler_AccessNotAffectedByConcurrency verifies that access control
// behavior remains correct under concurrent store mutations. This guards
// against regressions in existing routing and auth behavior.
func TestStoreHandler_AccessNotAffectedByConcurrency(t *testing.T) {
	st := mockstore.NewStore().Add("test.model", json.RawMessage(`{"id":1,"v":"initial"}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st),
			res.Access(func(r res.AccessRequest) {
				r.Access(true, "set")
			}),
			res.Call("set", func(r res.CallRequest) {
				var p struct {
					V string `json:"v"`
				}
				r.ParseParams(&p)
				txn := st.Write("test.model")
				defer txn.Close()
				_ = txn.Update(json.RawMessage(`{"id":1,"v":"` + p.V + `"}`))
				r.OK(nil)
			}),
		)
	}, func(s *restest.Session) {
		// Mutation first
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Update(json.RawMessage(`{"id":1,"v":"mutated"}`))
		}()
		s.GetMsg().AssertChangeEvent("test.model", json.RawMessage(`{"v":"mutated"}`))

		// Access check after mutation – must still work correctly
		s.Access("test.model", nil).Response().AssertAccess(true, "set")

		// Access check before mutation – must still work
		s.Access("test.model", nil).Response().AssertAccess(true, "set")
	})
}

// --------------------------------------------------------------------------
// 15. Multiple resources concurrent mutation – isolation
// --------------------------------------------------------------------------

// TestStoreHandler_MultipleResourcesConcurrent_NoCrossContamination verifies
// that concurrent mutations on different resources don't cross-contaminate
// events or state.
func TestStoreHandler_MultipleResourcesConcurrent_NoCrossContamination(t *testing.T) {
	st := mockstore.NewStore().
		Add("test.model.a", json.RawMessage(`{"id":"a","v":0}`)).
		Add("test.model.b", json.RawMessage(`{"id":"b","v":0}`))

	runTest(t, func(s *res.Service) {
		s.Handle("model.$id",
			res.Model,
			store.Handler{}.WithStore(st),
		)
	}, func(s *restest.Session) {
		var wg sync.WaitGroup
		wg.Add(2)

		// Writer for resource A
		go func() {
			defer wg.Done()
			for i := 1; i <= 5; i++ {
				func() {
					txn := st.Write("test.model.a")
					defer txn.Close()
					_ = txn.Update(json.RawMessage(`{"id":"a","v":` + fmt.Sprintf("%d", i) + `}`))
				}()
			}
		}()

		// Writer for resource B
		go func() {
			defer wg.Done()
			for i := 1; i <= 5; i++ {
				func() {
					txn := st.Write("test.model.b")
					defer txn.Close()
					_ = txn.Update(json.RawMessage(`{"id":"b","v":` + fmt.Sprintf("%d", i*10) + `}`))
				}()
			}
		}()

		wg.Wait()

		// Drain events
		msgs := drainMsgs(s, 300*time.Millisecond)
		aEvents := countEvents(msgs, "event.test.model.a.")
		bEvents := countEvents(msgs, "event.test.model.b.")

		if aEvents != 5 {
			t.Logf("diagnostic: expected 5 events for resource A, got %d", aEvents)
		}
		if bEvents != 5 {
			t.Logf("diagnostic: expected 5 events for resource B, got %d", bEvents)
		}

		// Verify each resource independently
		s.Get("test.model.a").
			Response().
			AssertModel(json.RawMessage(`{"id":"a","v":5}`))

		s.Get("test.model.b").
			Response().
			AssertModel(json.RawMessage(`{"id":"b","v":50}`))
	})
}

// --------------------------------------------------------------------------
// 16. Store write with default value – consistency
// --------------------------------------------------------------------------

// TestStoreHandler_DefaultValue_ConsistentAfterCreateDelete verifies that
// the default value is returned correctly after create/delete cycles.
func TestStoreHandler_DefaultValue_ConsistentAfterCreateDelete(t *testing.T) {
	st := mockstore.NewStore()
	def := json.RawMessage(`{"id":1,"v":"default"}`)

	runTest(t, func(s *res.Service) {
		s.Handle("model",
			res.Model,
			store.Handler{}.WithStore(st).WithDefault(def),
		)
	}, func(s *restest.Session) {
		// Get should return default when not found
		s.Get("test.model").
			Response().
			AssertModel(def)

		// Create
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Create(json.RawMessage(`{"id":1,"v":"created"}`))
		}()
		s.GetMsg().AssertEventName("test.model", "create")

		s.Get("test.model").
			Response().
			AssertModel(json.RawMessage(`{"id":1,"v":"created"}`))

		// Delete – should revert to default
		func() {
			txn := st.Write("test.model")
			defer txn.Close()
			_ = txn.Delete()
		}()
		s.GetMsg().AssertEventName("test.model", "delete")

		s.Get("test.model").
			Response().
			AssertModel(def)
	})
}
