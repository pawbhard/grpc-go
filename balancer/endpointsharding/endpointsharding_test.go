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

// TestChildBuilderSyncIdleNoRace verifies that when a childBuilder
// synchronously reports connectivity.Idle during Build() with auto-reconnect
// enabled, the spawned exitIdle goroutine synchronizes on childMu and neither
// races with epState.childLB assignment nor panics on a nil childLB.
func (s) TestChildBuilderSyncIdleNoRace(t *testing.T) {
	exitIdleCalled := make(chan struct{}, 1)
	stub.Register(t.Name(), stub.BalancerFuncs{
		Init: func(bd *stub.BalancerData) {
			bd.ClientConn.UpdateState(balancer.State{
				ConnectivityState: connectivity.Idle,
				Picker:            base.NewErrPicker(balancer.ErrNoSubConnAvailable),
			})
			// Give the spawned exitIdle goroutine a chance to run before
			// childBuilder returns, deterministically exercising the race
			// if childMu is not held around childBuilder.
			time.Sleep(10 * time.Millisecond)
		},
		ExitIdle: func(*stub.BalancerData) {
			select {
			case exitIdleCalled <- struct{}{}:
			default:
			}
		},
	})
	childBuilder := balancer.Get(t.Name()).Build

	cc := testutils.NewBalancerClientConn(t)
	es := NewBalancer(cc, balancer.BuildOptions{}, childBuilder, Options{})
	defer es.Close()

	if err := es.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: resolver.State{
			Endpoints: []resolver.Endpoint{{Addresses: []resolver.Address{{Addr: "1.1.1.1:1"}}}},
		},
	}); err != nil {
		t.Fatalf("UpdateClientConnState failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-exitIdleCalled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for ExitIdle to be called on child balancer")
	}
}
