/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package endpointsharding

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/internal/balancer/stub"
	"google.golang.org/grpc/internal/grpctest"
	"google.golang.org/grpc/internal/testutils"
	"google.golang.org/grpc/resolver"
)

type s struct {
	grpctest.Tester
}

func Test(t *testing.T) {
	grpctest.RunSubTests(t, s{})
}

func (s) TestRotateEndpoints(t *testing.T) {
	ep := func(addr string) resolver.Endpoint {
		return resolver.Endpoint{Addresses: []resolver.Address{{Addr: addr}}}
	}
	endpoints := []resolver.Endpoint{ep("1"), ep("2"), ep("3"), ep("4"), ep("5")}
	testCases := []struct {
		rval int
		want []resolver.Endpoint
	}{
		{
			rval: 0,
			want: []resolver.Endpoint{ep("1"), ep("2"), ep("3"), ep("4"), ep("5")},
		},
		{
			rval: 1,
			want: []resolver.Endpoint{ep("2"), ep("3"), ep("4"), ep("5"), ep("1")},
		},
		{
			rval: 2,
			want: []resolver.Endpoint{ep("3"), ep("4"), ep("5"), ep("1"), ep("2")},
		},
		{
			rval: 3,
			want: []resolver.Endpoint{ep("4"), ep("5"), ep("1"), ep("2"), ep("3")},
		},
		{
			rval: 4,
			want: []resolver.Endpoint{ep("5"), ep("1"), ep("2"), ep("3"), ep("4")},
		},
	}

	defer func(r func(int) int) {
		randIntN = r
	}(randIntN)

	for _, tc := range testCases {
		t.Run(fmt.Sprint(tc.rval), func(t *testing.T) {
			randIntN = func(int) int {
				return tc.rval
			}
			got := rotateEndpoints(endpoints)
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("rand=%v; rotateEndpoints(%v) = %v; want %v", tc.rval, endpoints, got, tc.want)
			}
		})
	}
}

type stateRecordingCC struct {
	balancer.ClientConn
	mu     sync.Mutex
	states []balancer.State
}

func (c *stateRecordingCC) UpdateState(s balancer.State) {
	c.mu.Lock()
	c.states = append(c.states, s)
	c.mu.Unlock()
}

func (c *stateRecordingCC) recordedStates() []balancer.State {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]balancer.State, len(c.states))
	copy(out, c.states)
	return out
}

// TestAutoReconnectDoesNotPublishIdle verifies that when auto-reconnect is
// enabled (DisableAutoReconnect == false), a child reporting connectivity.Idle
// is aggregated as connectivity.Connecting with ErrNoSubConnAvailable (never
// publishing Idle upstream) while still calling ExitIdle on the child. When
// DisableAutoReconnect == true, connectivity.Idle continues to be published.
func (s) TestAutoReconnectDoesNotPublishIdle(t *testing.T) {
	for _, disableAutoReconnect := range []bool{false, true} {
		name := fmt.Sprintf("DisableAutoReconnect=%v", disableAutoReconnect)
		t.Run(name, func(t *testing.T) {
			var childCC balancer.ClientConn
			exitIdleCh := make(chan struct{}, 1)
			balName := t.Name()
			stub.Register(balName, stub.BalancerFuncs{
				UpdateClientConnState: func(bd *stub.BalancerData, _ balancer.ClientConnState) error {
					childCC = bd.ClientConn
					bd.ClientConn.UpdateState(balancer.State{
						ConnectivityState: connectivity.Ready,
						Picker:            &testutils.TestConstPicker{},
					})
					return nil
				},
				ExitIdle: func(*stub.BalancerData) {
					select {
					case exitIdleCh <- struct{}{}:
					default:
					}
				},
			})

			cc := &stateRecordingCC{ClientConn: testutils.NewBalancerClientConn(t)}
			es := NewBalancer(cc, balancer.BuildOptions{}, balancer.Get(balName).Build, Options{
				DisableAutoReconnect: disableAutoReconnect,
			})
			defer es.Close()

			if err := es.UpdateClientConnState(balancer.ClientConnState{
				ResolverState: resolver.State{
					Endpoints: []resolver.Endpoint{{Addresses: []resolver.Address{{Addr: "1.1.1.1:1"}}}},
				},
			}); err != nil {
				t.Fatalf("UpdateClientConnState failed: %v", err)
			}

			// Transition child from Ready to Idle.
			childCC.UpdateState(balancer.State{
				ConnectivityState: connectivity.Idle,
				Picker:            base.NewErrPicker(balancer.ErrNoSubConnAvailable),
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			states := cc.recordedStates()
			if len(states) < 2 {
				t.Fatalf("recorded %d state updates, want at least 2", len(states))
			}
			last := states[len(states)-1]

			if !disableAutoReconnect {
				for i, st := range states {
					if st.ConnectivityState == connectivity.Idle {
						t.Fatalf("state update #%d published connectivity.Idle with auto-reconnect enabled", i)
					}
				}
				if last.ConnectivityState != connectivity.Connecting {
					t.Fatalf("last state = %v, want %v", last.ConnectivityState, connectivity.Connecting)
				}
				if _, err := last.Picker.Pick(balancer.PickInfo{}); err != balancer.ErrNoSubConnAvailable {
					t.Fatalf("last picker Pick() err = %v, want %v", err, balancer.ErrNoSubConnAvailable)
				}
				select {
				case <-exitIdleCh:
				case <-ctx.Done():
					t.Fatal("timed out waiting for ExitIdle to be called on child")
				}
			} else {
				if last.ConnectivityState != connectivity.Idle {
					t.Fatalf("last state = %v, want %v", last.ConnectivityState, connectivity.Idle)
				}
				select {
				case <-exitIdleCh:
					t.Fatal("ExitIdle called unexpectedly with DisableAutoReconnect=true")
				case <-time.After(50 * time.Millisecond):
				}
			}
		})
	}
}
